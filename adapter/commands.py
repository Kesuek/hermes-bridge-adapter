"""Commands module — /unified parser and command handlers (pure text replies).

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import secrets
import time
import uuid
from pathlib import Path

from .config import _now_iso, _safe_manifest_field
from .contracts import Command, Envelope
from .identity import Identity, normalize_address, normalize_entry_v2
from .log import get_logger
from .router import Router
from .state import StateCorrupt, load_unified_state
from .storage import JsonStore, mkdir_private
from .unified import expand_thread

_log = get_logger("commands")

_COMMAND_RE = re.compile(r"^/(unified|u)(?:\s+(.*))?$")
_SUB_ALIASES = {
    "c": "create", "j": "join", "l": "leave", "x": "exit",
    "m": "mode", "s": "switch", "st": "status", "me": "members",
    "d": "send", "h": "help", "?": "help",
}


def parse(text: str) -> Command | None:
    """Pure command recognizer.

    Token-bounded grammar ``^/(unified|u)(\\s|$)``: ``/unifiedfoo`` is an
    ordinary message, not a command. The ``/u`` alias normalizes its
    subcommand aliases (``/u c`` -> ``create``, ``/u ?`` -> ``help``).
    """
    stripped = (text or "").strip()
    match = _COMMAND_RE.match(stripped)
    if not match:
        return None
    head, rest = match.group(1), match.group(2) or ""
    parts = rest.split()
    if not parts:
        return Command(name="help", args=())
    sub = parts[0]
    if head == "u":
        sub = _SUB_ALIASES.get(sub, sub)
    if sub in ("?", "h"):
        sub = "help"
    return Command(name=sub, args=tuple(parts[1:]))


IDEMPOTENCY_SCHEMA = "idem1"


def idempotency_digest(namespace: str, key: str, subkey: str = "") -> str:
    """Canonical digest for one typed idempotency slot."""
    canon = json.dumps(
        [IDEMPOTENCY_SCHEMA, namespace, key, subkey],
        ensure_ascii=False, separators=(",", ":"),
    )
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def legacy_idempotency_digest(key: str, subkey: str = "") -> str:
    """Pre-fix digest layout: sha256(key) or sha256(f"{key}:{subkey}")."""
    raw = key if not subkey else f"{key}:{subkey}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class CreateResult(str):
    """Create reply text plus structured persistence outcome flags.

    Subclassing ``str`` keeps the legacy string surface (``in``/``str``)
    intact while ``ok``/``created`` tell callers whether a room was really
    persisted and therefore whether invites may be sent.
    """

    def __new__(cls, message, *, ok: bool = True, created: bool = False):
        obj = super().__new__(cls, message)
        obj.ok = bool(ok)
        obj.created = bool(created)
        obj.message = str(message)
        return obj


def _outbox_entry_matches(existing, expected) -> bool:
    """Whether an existing outbox entry describes the same delivery."""
    if not isinstance(existing, dict) or not isinstance(expected, dict):
        return False
    return (
        existing.get("bridge") == expected.get("bridge")
        and existing.get("target") == expected.get("target")
        and existing.get("text") == expected.get("text")
        and list(existing.get("attachments") or [])
        == list(expected.get("attachments") or [])
        and bool(existing.get("typing")) == bool(expected.get("typing"))
        and existing.get("reply_to") == expected.get("reply_to")
        and existing.get("thread_id") == expected.get("thread_id")
    )


class Commands:
    """Commands — see module docstring."""

    parse = staticmethod(parse)

    def __init__(self, host):
        self._host = host

    async def _send_reply(self, bridge: str, data: dict, message: str) -> None:
        """Write an outbox reply to the sender of a ``/unified`` command.

        The reply is an ordinary user-target message: it resolves the
        sender's qualified address through the router before the send
        module writes the outbox entry.
        """
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        raw_target = f"{bridge}~{chat_id}"
        router = getattr(self._host, "router", None)
        if router is not None:
            target = router.resolve(raw_target)
            if target.scope == "drop":
                raise RuntimeError(
                    f"/unified command reply to {raw_target} not routable: "
                    f"{target.drop_reason} ({target.detail})")
        result = await self._host._write_outbox(bridge, raw_target, text=message)
        if getattr(result, "success", result) is False:
            raise RuntimeError(
                f"/unified command reply to {raw_target} not accepted — the "
                "command is not confirmed, row stays for the retry")

    def _reply_target(self, bridge: str, data: dict) -> tuple[str, str]:
        """Return ``(raw_target, error)`` for a command reply.

        ``error`` is empty iff the reply target resolves to a USER delivery
        (``router.decide(...).kind == "user"``). Validating before the handler
        runs keeps an unroutable reply from raising after a side effect.
        """
        chat_id = (
            (data.get("chat", {}) or {}).get("id", "")
            or data.get("sender", "")
        )
        raw_target = f"{bridge}~{chat_id}"
        router = getattr(self._host, "router", None)
        # Offline/unit harnesses often run without any registered bridge
        # (and stub ``_send_reply``); without a registry there is nothing to
        # validate against, so the pre-check stays inert until bridges exist.
        if router is None or not getattr(self._host, "_bridges", None):
            return raw_target, ""
        decision = router.decide(router.resolve(raw_target))
        if decision.kind != "user":
            return raw_target, (
                f"/unified command reply to {raw_target} not routable: "
                f"{decision.drop_reason} ({decision.detail})"
            )
        return raw_target, ""

    async def _handle_unified_command(
        self, bridge: str, data: dict, filepath: Path
    ) -> str | None:
        """Parse and dispatch a ``/unified`` command from an inbox message.

        Bridge-origin commands reply through the outbox; ``bridge == "llm"``
        has no bridge reply path and returns the reply text to the caller
        (which records it in the infobox) instead.
        """
        cmd = parse(data.get("text", "") or "")
        if cmd is None:
            return None
        sub = cmd.name
        args = list(cmd.args)

        # the dispatch dict is the single dispatch mechanism — every
        # subcommand maps to a ``_run_*`` wrapper with the uniform
        # (bridge, data, args) -> str signature, so argument parsing and the
        # exact usage strings live in one place per subcommand and can no
        # longer drift between two dispatch sites.
        dispatch = {
            "help": self._host._run_help,
            "create": self._host._run_create,
            "status": self._host._run_status,
            "join": self._host._run_join,
            "leave": self._host._run_leave,
            "exit": self._host._run_exit,
            "members": self._host._run_members,
            "mode": self._host._run_mode,
            "switch": self._host._run_switch,
            "send": self._host._run_send,
            "invite": self._host._run_invite,
            "identity": self._host._run_identity,
            "set": self._host._run_set,
            "protokoll": self._host._run_protokoll,
        }
        handler = dispatch.get(sub)
        if bridge == "llm":
            if handler is None:
                return f"Unknown /unified command '{sub}'. Try /unified help."
            return await handler(bridge, data, args)
        _raw_target, error = self._reply_target(bridge, data)
        if error:
            raise RuntimeError(error)
        if handler is None:
            reply = f"Unknown /unified command '{sub}'. Try /unified help."
        else:
            reply = await handler(bridge, data, args)
        await self._host._send_reply(bridge, data, reply)
        return None

    async def _run_help(self, bridge: str, data: dict, args: list) -> str:
        return self._host._unified_help_text()

    async def _run_create(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified create <name> [invite <addr> ...]"
        rest = list(args[1:])
        if rest and rest[0] == "invite":
            members = ()
            invitees = rest[1:]
        else:
            members = tuple(rest)
            invitees = []
        result = self._host._cmd_unified_create(
            bridge, data, name, members=members)
        message = str(result)
        if (invitees
                and getattr(result, "ok", False)
                and getattr(result, "created", False)):
            message += await self._send_invites(name, invitees)
        return message

    async def _send_invites(self, name: str, addresses) -> str:
        """Send invite messages; invitees join themselves with /unified join."""
        thread = self._host._unified_threads.get(name)
        parts = []
        for address in addresses:
            if thread is None:
                parts.append(
                    f"Invite rejected for '{address}': thread '{name}' not found.")
                continue
            member, error = self._member_from_address(address)
            if member is None:
                parts.append(f"Invite rejected for '{address}': {error}")
                continue
            key = f"{member['bridge']}:{member['chat_id']}"
            if key in thread.get("members", {}):
                parts.append(f"{address} is already a member of '{name}'.")
                continue
            invite_text = (
                f"You are invited to unified thread '{name}'. "
                f"Reply with /unified join {name} to join."
            )
            result = await self._host._write_outbox(
                member["bridge"], member["chat_id"], text=invite_text)
            if getattr(result, "success", result) is not True:
                parts.append(
                    f"Invite to {address} failed: "
                    f"{getattr(result, 'error', '') or 'write failed'}")
            else:
                parts.append(
                    f"Invited {address} to '{name}' "
                    f"(join with /unified join {name}).")
        return (" " + " ".join(parts)) if parts else ""

    async def _run_invite(self, bridge: str, data: dict, args: list) -> str:
        name = ""
        addr = ""
        if len(args) >= 2 and args[0] in self._host._unified_threads:
            name, addr = args[0], args[1]
        elif len(args) == 1:
            addr = args[0]
            person = self._host._resolve_identity(bridge, data.get("sender", ""))
            name = self._host._active_threads.get(person, "")
            if not name:
                name = self._host._find_unified_for_member(
                    bridge,
                    (data.get("chat", {}) or {}).get("id", "")
                    or data.get("sender", ""),
                ) or ""
        if not name:
            if len(args) < 2:
                return "Usage: /unified invite <name> <addr> (or activate a thread first)"
            name, addr = args[0], args[1]
        return self._cmd_unified_invite(bridge, data, name, addr)

    async def _run_status(self, bridge: str, data: dict, args: list) -> str:
        return self._host._cmd_unified_status(bridge, data)

    async def _run_join(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified join <name>"
        return self._host._cmd_unified_join(bridge, data, name)

    async def _run_leave(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified leave <name>"
        return self._host._cmd_unified_leave(bridge, data, name)

    async def _run_exit(self, bridge: str, data: dict, args: list) -> str:
        return self._host._cmd_unified_exit(bridge, data)

    async def _run_members(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified members <name>"
        return self._host._cmd_unified_members(bridge, data, name)

    async def _run_mode(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        mode = args[1] if len(args) > 1 else ""
        if not name or not mode:
            return "Usage: /unified mode <name> <participant|reactive|off|silent|protokoll>"
        return self._host._cmd_unified_mode(bridge, data, name, mode)

    async def _run_switch(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified switch <name>"
        return self._host._cmd_unified_switch(bridge, data, name)

    async def _run_send(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        message = " ".join(args[1:]) if len(args) > 1 else ""
        if not name or not message:
            return "Usage: /unified send <name> <message>"
        return await self._host._cmd_unified_send(bridge, data, name, message)

    async def _run_identity(self, bridge: str, data: dict, args: list) -> str:
        # /unified identity claim <bridge>~<target>
        # /unified identity confirm <code>
        action = args[0] if args else ""
        if action == "claim":
            target = args[1] if len(args) > 1 else ""
            if not target:
                return "Usage: /unified identity claim <bridge>~<target>"
            return await self._host._cmd_unified_identity_claim(bridge, data, target)
        if action == "confirm":
            code = args[1] if len(args) > 1 else ""
            if not code:
                return "Usage: /unified identity confirm <code>"
            return self._host._cmd_unified_identity_confirm(bridge, data, code)
        return "Usage: /unified identity <claim|confirm> ..."

    async def _run_set(self, bridge: str, data: dict, args: list) -> str:
        # /unified set username <name>
        field = args[0] if args else ""
        if field == "username":
            name = " ".join(args[1:]) if len(args) > 1 else ""
            if not name:
                return "Usage: /unified set username <name>"
            return self._host._cmd_unified_set_username(bridge, data, name)
        return "Usage: /unified set username <name>"

    async def _run_protokoll(self, bridge: str, data: dict, args: list) -> str:
        # /unified protokoll open <thread> [sitzung]
        # /unified protokoll close <thread>
        action = args[0] if args else ""
        name = args[1] if len(args) > 1 else ""
        if action == "open":
            sitzung = args[2] if len(args) > 2 else ""
            if not name:
                return "Usage: /unified protokoll open <name> [sitzung]"
            return self._host._cmd_unified_protokoll_open(bridge, data, name, sitzung)
        if action == "close":
            if not name:
                return "Usage: /unified protokoll close <name>"
            return self._host._cmd_unified_protokoll_close(bridge, data, name)
        return "Usage: /unified protokoll <open|close> <name> [sitzung]"

    @staticmethod
    def _unified_help_text() -> str:
        return (
            "Unified Threads — commands (alias /u, e.g. /u c = /unified create):\n"
            "  /u c <name>                  create <name> — new thread\n"
            "  /u c <name> invite <addr>    create + send an invite (join with /u j)\n"
            "  /u j <name>                  join <name> — join a thread\n"
            "  /u l <name>                  leave <name> — remove membership\n"
            "  /u s <name>                  switch <name> — set active thread\n"
            "  /u x                         exit — leave session, back to normal chat\n"
            "  /u d <name> <msg>            send <name> <msg> — one-shot multicast\n"
            "  /u me <name>                 members <name> — list members\n"
            "  /u st                        status — list your threads\n"
            "  /u m <name> <mode>           mode — participant | reactive | off | silent | protokoll\n"
            "  set username <name>          set your display name\n"
            "  identity claim <bridge>~<target>   claim you are also that identity\n"
            "  identity confirm <code>      confirm a claim with the code\n"
            "  protokoll open <name> [sitzung]    open a protokoll session (leader-only)\n"
            "  protokoll close <name>       close + write the protokoll artifact (leader-only)\n"
            "  /u h | /u ? | help           this help\n\n"
            "Members share one agent session across bridges. Reply to a "
            "thread with the address unified~<name> (multicast to all members)."
        )

    def _member_from_address(self, address: str) -> tuple[dict | None, str | None]:
        """Resolve one member address through the router into a member record."""
        router = getattr(self._host, "router", None)
        if router is None:
            return None, f"router unavailable for '{address}'"
        target = router.resolve(address)
        decision = router.decide(target)
        if decision.kind == "drop":
            return None, target.detail or target.drop_reason or "invalid target"
        if decision.kind == "llm":
            return {
                "bridge": "llm", "chat_id": "llm", "user_id": "llm",
                "user_name": "llm", "person": "llm",
                "joined_at": _now_iso(),
                "addresses": [{"bridge": "llm", "chat_id": "llm",
                               "user_id": "llm"}],
            }, None
        if decision.kind == "user":
            mb, mc = target.bridge, target.recipient
            return {
                "bridge": mb, "chat_id": mc, "user_id": mc,
                "user_name": mc,
                "person": self._host._resolve_identity(mb, mc),
                "joined_at": _now_iso(),
                "addresses": [{"bridge": mb, "chat_id": mc,
                               "user_id": mc}],
            }, None
        return None, f"unsupported member address '{address}'"

    def _add_member_addresses(self, thread: dict, addresses) -> tuple[list, list]:
        added, rejected = [], []
        members = thread.setdefault("members", {})
        for address in addresses or ():
            member, error = self._member_from_address(address)
            if member is None:
                rejected.append(f"{address}: {error}")
                continue
            key = f"{member['bridge']}:{member['chat_id']}"
            if key in members:
                continue
            members[key] = member
            added.append(f"{member['bridge']}~{member['chat_id']}" if member["bridge"] != "llm" else "llm")
        return added, rejected

    def _cmd_unified_invite(self, bridge: str, data: dict, name: str,
                            address: str) -> str:
        """Invite one resolved address into a unified thread."""
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        member, error = self._member_from_address(address)
        if member is None:
            return f"Cannot invite '{address}': {error}"
        members = thread.setdefault("members", {})
        key = f"{member['bridge']}:{member['chat_id']}"
        if key in members:
            return f"{address} is already a member of '{name}'."
        members[key] = member
        if not self._host._save_unified_threads():
            members.pop(key, None)
            return f"Failed to persist invite of '{address}' to '{name}'."
        return f"Invited {address} to unified thread '{name}'."

    def _cmd_unified_create(self, bridge: str, data: dict, name: str,
                            members=()) -> str:
        """Create a unified thread with the sender as first member."""
        if not name:
            return CreateResult(
                "Usage: /unified create <name>", ok=False, created=False)
        existing = self._host._unified_threads.get(name)
        if existing is not None:
            if existing.get("members"):
                return CreateResult(
                    f"Unified thread '{name}' already exists.",
                    ok=True, created=False)
            # F19: an orphan placeholder left by the journal replay has
            # recovered content but no member metadata (no routing). The
            # create adopts the thread: the recovered content stays in its
            # buffer and the creator's membership makes it reachable again.
            member = self._host._unified_member_record(bridge, data)
            # F19: keep the pre-adoption shape so a failed persist rolls the
            # in-RAM membership back (the disk truth stays adopted=False)
            previous = {k: (k in existing, existing.get(k))
                        for k in ("name", "created_at", "created_by",
                                  "members", "aliases", "mode")}
            existing.setdefault("name", name)
            existing.setdefault("created_at", _now_iso())
            existing.setdefault("created_by", data.get("sender", ""))
            existing["members"] = {
                self._host._unified_member_key(bridge, data): member}
            existing.setdefault("aliases", [])
            existing.setdefault("mode", "participant")
            if not self._host._save_unified_threads():
                for key, (was_there, old_value) in previous.items():
                    if was_there:
                        existing[key] = old_value
                    else:
                        existing.pop(key, None)
                return CreateResult(
                    f"Failed to persist adopted unified thread '{name}'.",
                    ok=False, created=False)
            return CreateResult(
                f"Adopted recovered unified thread '{name}' — you are the "
                f"first member. Reply to unified~{name}.",
                ok=True, created=True)
        system_origin = bool(data.get("_system_origin"))
        member_map = {}
        if not system_origin:
            member = self._host._unified_member_record(bridge, data)
            member_map[self._host._unified_member_key(bridge, data)] = member
        thread = {
            "name": name,
            "created_at": _now_iso(),
            "created_by": data.get("sender", ""),
            "members": member_map,
            "aliases": [],
            "mode": "participant",
        }
        added, rejected = self._add_member_addresses(thread, members)
        self._host._unified_threads[name] = thread
        if not self._host._save_unified_threads():
            self._host._unified_threads.pop(name, None)
            return CreateResult(
                f"Failed to persist unified thread '{name}'.",
                ok=False, created=False)
        if system_origin:
            message = f"Created unified thread '{name}'."
        else:
            message = (
                f"Created unified thread '{name}'. You are the first member. "
                f"Reply to unified~{name}."
            )
        if added:
            message += f" Added: {', '.join(added)}."
        if rejected:
            message += f" Rejected: {'; '.join(rejected)}."
        return CreateResult(message, ok=True, created=True)

    def _cmd_unified_status(self, bridge: str, data: dict) -> str:
        """List all unified threads, the merged identities, and usernames.

        The thread listing is unchanged; the trailing "Identities" section
        groups each canonical person's addresses (from the identity map) and
        shows the display name set via ``/unified set username``.
        """
        if not self._host._unified_threads and not self._host._identity_map:
            return "No unified threads yet. Create one with /unified create <name>."
        lines = ["Unified threads:"]
        for name, thread in self._host._unified_threads.items():
            if thread.get("_llm_direct"):
                continue
            n = len(thread.get("members", {}))
            lines.append(f"  • {name} — {n} member(s), mode={thread.get('mode', 'participant')}")
        # Identities section: show merged addresses per person + username.
        if self._host._identity_map:
            lines.append("")
            lines.append("Identities:")
            for person, entry in self._host._identity_map.items():
                if isinstance(entry, dict):
                    addrs = list(entry.get("addresses", []))
                else:
                    addrs = list(entry)
                display = self._host._usernames.get(person, person)
                lines.append(f"  • {display} ({person}) — {', '.join(addrs) or '(no aliases)'}")
        return "\n".join(lines)

    def _cmd_unified_members(self, bridge: str, data: dict, name: str) -> str:
        """List the members of a unified thread."""
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        members = thread.get("members", {})
        if not members:
            return f"Unified thread '{name}' has no members."
        lines = [f"Members of '{name}':"]
        for m in members.values():
            lines.append(f"  • {m['user_name']} ({m['user_id']}) — {m['bridge']}~{m['chat_id']}")
        return "\n".join(lines)

    def _cmd_unified_join(self, bridge: str, data: dict, name: str) -> str:
        """Add the sender as a member of a unified thread.

        If the sender's canonical identity (per the identity map) is
        already a member, merge the new ``{bridge}:{chat_id}`` address
        into the existing member's ``addresses`` array instead of creating
        a duplicate entry. The primary member key stays the first address
        the person joined from; ``_find_unified_for_member`` also scans
        ``addresses`` so inbound messages from any merged bridge still
        route to the thread.
        """
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        key = self._host._unified_member_key(bridge, data)
        members = thread["members"]
        if key in members:
            return f"You are already a member of '{name}'."
        # dedup: same person from a second bridge → merge.
        person = self._host._resolve_identity(bridge, data.get("sender", ""))
        for m in members.values():
            if m.get("person") == person:
                addr = {
                    "bridge": bridge,
                    "chat_id": data.get("chat", {}).get("id", "") or data.get("sender", ""),
                    "user_id": data.get("sender", ""),
                }
                if addr not in m.setdefault("addresses", []):
                    m["addresses"].append(addr)
                self._host._save_unified_threads()
                self._host._paused_threads.get(person, set()).discard(name)
                self._host._save_paused_threads()
                return f"Joined unified thread '{name}'. Reply to unified~{name}."
        thread["members"][key] = self._host._unified_member_record(bridge, data)
        self._host._save_unified_threads()
        self._host._paused_threads.get(person, set()).discard(name)
        self._host._save_paused_threads()
        return f"Joined unified thread '{name}'. Reply to unified~{name}."

    def _cmd_unified_leave(self, bridge: str, data: dict, name: str) -> str:
        """Remove the sender from a unified thread."""
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        key = self._host._unified_member_key(bridge, data)
        if key not in thread.get("members", {}):
            return f"You are not a member of '{name}'."
        del thread["members"][key]
        self._host._save_unified_threads()
        return f"Left unified thread '{name}'."

    def _cmd_unified_exit(self, bridge: str, data: dict, name: str = "") -> str:
        """Leave the unified session and return to normal chat.

        Pauses the sender's routing out of the given thread (or all their
        threads if no name given): their messages from a member chat go back
        to the normal per-bridge chat (own agent session), even though they
        stay a member. Does NOT remove membership (that's `leave`). Re-enter
        with /unified switch <name> or /unified join <name>.
        """
        person = self._host._resolve_identity(bridge, data.get("sender", ""))
        paused = self._host._paused_threads.setdefault(person, set())
        if name:
            if name not in self._host._unified_threads:
                return f"Unified thread '{name}' not found."
            paused.add(name)
        else:
            # Exit all threads this person is a member of.
            for tname, thread in self._host._unified_threads.items():
                if self._host._person_in_thread(thread, person):
                    paused.add(tname)
        self._host._save_paused_threads()
        if name:
            return f"Exited unified thread '{name}'. Messages from its chats now go to the normal chat."
        return "Exited the unified session. Your messages now go to the normal chat."

    def _person_in_thread(self, thread: dict, person: str) -> bool:
        """Return True if ``person`` is a member of ``thread`` (by key or address)."""
        for key, m in thread.get("members", {}).items():
            if m.get("person") == person or m.get("user_id") == person:
                return True
            for addr in m.get("addresses", []):
                if addr.get("user_id") == person:
                    return True
        return False

    def _cmd_unified_mode(self, bridge: str, data: dict, name: str, mode: str) -> str:
        """Set the mode of a unified thread (implements the logic)."""
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        if mode not in self._host.UNIFIED_MODES:
            return f"Invalid mode '{mode}'. Valid: {', '.join(self._host.UNIFIED_MODES)}."
        thread["mode"] = mode
        self._host._save_unified_threads()
        return f"Mode of '{name}' set to '{mode}'."

    def _cmd_unified_switch(self, bridge: str, data: dict, name: str) -> str:
        """Set the user's active thread.

        Only allowed on threads the user is already a member of — switch is
        "pick which of my threads is active", not "join a new one". If the
        user isn't a member, reject with a clear message so they join first.
        The active thread is stored per canonical person (identity map),
        so the same person on two bridges switches once.
        """
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        person = self._host._resolve_identity(bridge, data.get("sender", ""))
        # Membership check: the person must be a member (via their canonical
        # identity) OR via any of their bridge addresses matching the sender.
        is_member = False
        for m in thread.get("members", {}).values():
            if m.get("person") == person:
                is_member = True
                break
            for addr in m.get("addresses", []):
                if addr.get("user_id") == data.get("sender", ""):
                    is_member = True
                    break
        if not is_member:
            return (
                f"You are not a member of '{name}'. "
                f"Join it first with /unified join {name}."
            )
        self._host._active_threads[person] = name
        # switching back into a thread unpauses it.
        self._host._paused_threads.get(person, set()).discard(name)
        self._host._save_active_threads()
        self._host._save_paused_threads()
        return f"Switched to unified thread '{name}'. Your messages now go there."

    async def _cmd_unified_send(
        self, bridge: str, data: dict, name: str, message: str
    ) -> str:
        """Send a one-shot message to a unified thread (multicast), without
        switching the active thread .

        Uses the existing ``send("unified~<name>", ...)`` multicast path —
        every member's routable address gets one outbox file. No membership
        check on the sender: the framework's auth already gates who may
        address the bridge, and ``send`` itself rejects unknown threads.
        """
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        if not message:
            return "Usage: /unified send <name> <message>"
        result = await self._host.send(f"unified~{name}", message)
        if result.success:
            return f"Sent to unified thread '{name}'."
        return f"Send failed: {result.error}"

    async def _cmd_unified_identity_claim(
        self, bridge: str, data: dict, target: str
    ) -> str:
        """Claim that the sender is also the target identity.

        Sends a 6-digit code to the target bridge. The claim is only activated
        when the target confirms the code (``/unified identity confirm <code>``),
        proving control of both accounts (challenge-response). The pending
        claim is persisted to ``pending_claims.json`` so it survives a restart.
        """
        normalized_target = normalize_address(target)
        if normalized_target is None:
            return "Usage: /unified identity claim <bridge>~<target>"
        target = normalized_target
        target_bridge, _, target_id = target.partition("~")
        if target_bridge not in self._host._bridges:
            return (
                f"Unknown bridge '{target_bridge}'. "
                f"Registered: {', '.join(self._host._bridges) or '(none)'}"
            )
        router = getattr(self._host, "router", None)
        if router is not None:
            resolved = router.resolve(target)
            if resolved.scope == "drop":
                return (
                    f"Target '{target}' is not valid: "
                    f"{resolved.detail or resolved.drop_reason}"
                )
        source = f"{bridge}~{data.get('sender', '')}"
        code = f"{secrets.randbelow(1_000_000):06d}"
        claim_id = str(uuid.uuid4())[:8]
        self._host._pending_claims[claim_id] = {
            "code": code,
            "source": source,
            "target": target,
            "expires": time.time() + 300,  # 5 min
            "attempts": 0,
        }
        self._host._save_pending_claims()
        # Send the code to the target bridge so only someone who reads that
        # bridge can confirm (challenge-response).
        await self._host._write_outbox(target_bridge, target, text=f"Identity claim code: {code}")
        # the code is the challenge secret and proves control of the
        # *target* account. It must NOT be echoed back to the claimer — otherwise
        # anyone who can issue a claim can confirm it themselves without ever
        # reading the target bridge. The claimer only needs to know that a code
        # was sent and how the target confirms it.
        return (
            f"Claim sent. A 6-digit code was sent to {target}. "
            f"Have them confirm it with /unified identity confirm from {target_bridge}."
        )

    def _cmd_unified_identity_confirm(
        self, bridge: str, data: dict, code: str
    ) -> str:
        """Confirm an identity claim with the code.

        The confirm must come from the claimed target bridge/identity — only
        someone who reads the target bridge received the code, so matching it
        proves control of both accounts (challenge-response). On success the
        target alias is merged into the source person's identity-map entry and
        the pending claim is cleared.

        Two-pass flow: a wrong code is a FULL miss only when it
        matches none of the candidate claims — then every candidate gets an
        attempt and expired-counted ones are dropped (brute-force guard).
        A matching code confirms exactly that one claim and must not burn
        attempts on unrelated claims of the same bridge (review finding
        2026-09-13: same-bridge griefing; the 2026-08-11 fix only covered
        the cross-bridge case).
        """
        now = time.time()
        # Candidates: open, unexpired claims whose TARGET bridge matches the
        # sender's bridge (as before).
        candidates = [
            (claim_id, claim)
            for claim_id, claim in list(self._host._pending_claims.items())
            if claim["target"].partition("~")[0] == bridge
            and now <= claim["expires"]
        ]
        # Pass 1 (match): confirm the one claim whose code matches — no
        # attempt is counted anywhere on a hit.
        for claim_id, claim in candidates:
            if claim["code"] != code:
                continue
            # The confirm must come from the target bridge/identity.
            target_bridge, _, target_id = claim["target"].partition("~")
            if bridge != target_bridge or data.get("sender", "") != target_id:
                return "Confirm must come from the claimed target identity."
            # Merge: add the source and target qualified addresses to the
            # source person's entry (normalizing any existing v1 entry).
            source_bridge, source_sep, source_id = claim["source"].partition("~")
            if not source_sep:
                return "Confirm must come from the claimed target identity."
            person = self._host._resolve_identity(source_bridge, source_id)
            entry = self._host._identity_map.get(person)
            if isinstance(entry, list):
                return (
                    "Legacy identity entry is a bare list and cannot be "
                    "updated automatically."
                )
            addresses = (
                normalize_entry_v2(person, entry)["addresses"]
                if isinstance(entry, dict) else []
            )
            for address in (
                f"{source_bridge}~{source_id}",
                f"{target_bridge}~{target_id}",
            ):
                normalized = normalize_address(address)
                if normalized is not None and normalized not in addresses:
                    addresses.append(normalized)
            self._host._identity_map[person] = {"addresses": addresses}
            self._host._save_identity_map()
            del self._host._pending_claims[claim_id]
            self._host._save_pending_claims()
            return f"Confirmed. {source_id} and {target_id} are now the same person."
        # Pass 2 (miss): the code matched no candidate — count one attempt on
        # every candidate and drop those that reach the attempt cap. This
        # stays the brute-force guard against code guessing on one's own
        # claim (review finding 2026-08-10); cross- and same-bridge
        # bystanders are only touched on a genuine miss.
        changed = bool(candidates)
        for claim_id, claim in candidates:
            claim["attempts"] = claim.get("attempts", 0) + 1
            if claim["attempts"] >= self._host.IDENTITY_CONFIRM_MAX_ATTEMPTS:
                del self._host._pending_claims[claim_id]
        # Expired candidates were filtered out above; purge them from the
        # persisted map so expired claims do not linger.
        expired = [
            claim_id
            for claim_id, claim in self._host._pending_claims.items()
            if claim["target"].partition("~")[0] == bridge and time.time() > claim["expires"]
        ]
        for claim_id in expired:
            del self._host._pending_claims[claim_id]
            changed = True
        if changed:
            self._host._save_pending_claims()
        return "Invalid or unknown code."

    def _cmd_unified_set_username(self, bridge: str, data: dict, name: str) -> str:
        """Set the display name of the sender's canonical person.

        Stored per canonical person (identity map) so the same person on two
        bridges sets it once. Persisted to ``usernames.json``.
        """
        if not name:
            return "Usage: /unified set username <name>"
        person = self._host._resolve_identity(bridge, data.get("sender", ""))
        self._host._usernames[person] = name
        self._host._save_usernames()
        return f"Username set to '{name}'."

# ── out-of-process system ingress execution ──────────────────────────
#
# Standalone is a thin ingress: cron hands a message in, and this module
# builds the execution context, loads unified state fail-closed, runs the
# shared command parser/handlers (or routes a plain send), and persists.
# A corrupt unified_threads.json raises StateCorrupt instead of becoming
# an empty state, so no command mutates or overwrites the original bytes.


async def run_system_message(bridge_dir_or_host, extra=None, chat_id="",
                             message="", thread_id=None, media_files=None,
                             force_document=False,
                             idempotency_key=None) -> dict:
    """Execute one out-of-process cron/system message.

    Out-of-process ingress (cron/standalone) delivers plain messages to the
    router only; every ``/unified`` command is refused here — creating rooms
    and sending invites belongs to the adapter's command path, never to a
    recurring cron delivery.
    """
    if parse(message) is not None:
        _log.info("system ingress refused /unified command: plain messages only")
        return {
            "error": (
                "bridge standalone send: /unified commands are not supported "
                "out-of-process (only plain messages are routed)"
            ),
        }
    if hasattr(bridge_dir_or_host, "_bridge_dir"):
        host = bridge_dir_or_host
    else:
        try:
            host = _SystemCommandContext(
                Path(bridge_dir_or_host), dict(extra or {}))
        except StateCorrupt as exc:
            _log.error(
                "system command refused: unified state unreadable: %s", exc)
            return {
                "error": (
                    "bridge standalone send: unified state unreadable — "
                    f"refusing to modify ({exc})"
                ),
            }
    runner = _SystemCommandRunner(host)
    return await runner.deliver(
        chat_id, message, thread_id=thread_id, media_files=media_files,
        force_document=force_document, idempotency_key=idempotency_key,
    )


class _SystemCommandContext:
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
        # Fail closed: StateCorrupt propagates to run_system_message, which
        # reports the error without running any command or writing state.
        return load_unified_state(self._bridge_dir / "unified_threads.json")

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

    def _read_outbox_entry(self, path: Path):
        try:
            value = self._store.read(path)
        except (OSError, ValueError):
            return None
        return value if isinstance(value, dict) else None

    async def _write_outbox(self, bridge, chat_id, text="", attachments=None,
                            typing=False, reply_to=None, thread_id=None,
                            metadata=None, idempotency_key=None,
                            idempotency_namespace="direct",
                            idempotency_subkey="", staged=False):
        from gateway.platforms.base import SendResult

        outbox_dir = self._bridge_dir / "outbox" / bridge
        mkdir_private(outbox_dir)
        base_entry = {
            "bridge": bridge,
            "target": chat_id,
            "text": text,
            "attachments": attachments or [],
            "typing": bool(typing),
            "reply_to": reply_to,
            "thread_id": thread_id,
            "metadata": dict(metadata or {}),
        }
        if idempotency_key:
            digest = idempotency_digest(
                idempotency_namespace, idempotency_key, idempotency_subkey)
            filepath = outbox_dir / f"relay-{digest}.json"
            entry = {"id": f"out_{digest[:8]}", **base_entry}
            candidates = [filepath]
            if idempotency_namespace == "direct" and idempotency_subkey == "":
                legacy = outbox_dir / (
                    f"relay-{legacy_idempotency_digest(idempotency_key)}.json")
                if legacy != filepath:
                    candidates.append(legacy)
            for candidate in candidates:
                if candidate.exists():
                    existing = self._read_outbox_entry(candidate)
                    if _outbox_entry_matches(existing, entry):
                        return SendResult(
                            success=True, message_id=str(existing["id"]))
                    return SendResult(
                        success=False, message_id="",
                        error=(
                            "bridge standalone send: idempotency key "
                            f"conflict ({candidate})"
                        ),
                        error_kind="idempotency",
                    )
            created = self._store.create_atomic(
                filepath, entry,
                matches=lambda p, value: _outbox_entry_matches(
                    self._read_outbox_entry(p), value),
            )
            existing = self._read_outbox_entry(filepath)
            if created and existing is not None and _outbox_entry_matches(
                    existing, entry):
                return SendResult(
                    success=True, message_id=str(existing.get("id") or entry["id"]))
            return SendResult(
                success=False, message_id="",
                error=(
                    "bridge standalone send: idempotency key conflict "
                    f"({filepath})"
                ),
                error_kind="idempotency",
            )
        msg_id = str(uuid.uuid4())
        entry = {"id": f"out_{msg_id[:8]}", **base_entry}
        filepath = outbox_dir / f"{msg_id}.json"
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
                envelope=Envelope(origin="llm", sender="llm", text=text),
                label="llm")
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


class _SystemCommandRunner:
    """Runs one out-of-process system message against an execution host."""

    def __init__(self, host):
        self._host = host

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
                text=text, envelope=envelope, label="cron",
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
                extra = {}
                if idempotency_key:
                    extra = {
                        "idempotency_key": idempotency_key,
                        "idempotency_namespace": "fanout",
                        "idempotency_subkey": copy.copy_key,
                    }
                result = await self._host._write_outbox(
                    decision.bridge, decision.target,
                    text=copy.envelope.text, **extra,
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
