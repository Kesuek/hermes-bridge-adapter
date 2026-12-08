"""
Bridge Adapter — Hermes Gateway Platform Plugin.

Polls JSON files from inbox/ directories (written by external services),
dispatches them as MessageEvents to the Gateway, and writes outgoing
messages as JSON files to outbox/ directories.

Attachments are stored in a shared media/ directory under the bridge dir,
so both adapter and wrapper use consistent relative paths.

Directory structure::

    <bridge_dir>/
    ├── inbox/<bridge>/       ← written by external service, read by adapter
    ├── outbox/<bridge>/      ← written by adapter, read by external service
    ├── status/<bridge>/      ← written by external service, read by adapter
    └── media/
        ├── <bridge>/incoming/  ← incoming attachments (wrapper → adapter)
        └── <bridge>/outgoing/  ← outgoing attachments (adapter → wrapper)
"""

import ast
import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import shutil
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

try:
    import hermes_yaml as yaml_mod
except ImportError:  # Hermes releases before hermes_yaml shipped
    import yaml as yaml_mod

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)
from gateway.session import SessionSource

logger = logging.getLogger(__name__)

DEFAULT_POLL_INTERVAL = 1.0  # seconds
MAX_MESSAGE_LENGTH = 4000
MEDIA_CLEANUP_MAX_AGE = 86400  # 24h
OUTBOX_CLEANUP_MAX_AGE = 3600  # 1h
CLEANUP_INTERVAL = 300  # 5min
STATUS_POLL_INTERVAL = 60  # 1min
REGISTRY_POLL_INTERVAL = 5.0  # seconds
REGISTRY_DIR_NAME = "registry"
MANIFEST_FIELDS = ["name", "service", "host", "target_format", "capabilities"]
# T-183: whitelist for the manifest-declared ``inbound_rules`` echo hook.
# Drop-only by design — a wrapper may narrow what reaches the core, never
# widen what is authorized (authorization stays core-owned, no hook).
INBOUND_RULE_KEYS = ("echo_marker", "drop_empty_from", "drop_own_sender")
# The manifest service type for agent-to-agent transports: agents may
# intentionally stay silent (NO_REPLY), so these turns carry
# reply_expected=False instead of the human-chat default (unknown → silence
# gets rejected with an auto notice, whose delivery the a2a-service then
# mirrors back — the double-echo loop).
A2A_AGENT_SERVICE = "a2a-service"
DEFAULT_MENTION_PATTERNS = [
    r"(?<![\w@])@?hermes\s+agent\b[,:\-]?",
    r"(?<![\w@])@?hermes\b[,:\-]?",
]

# Patterns already reported as invalid, so a bad config line warns once, not every poll.
_WARNED_BAD_PATTERNS: set = set()


def _parse_list_option(raw) -> list:
    """Normalize a list-valued option to a list of non-empty strings.

    Accepts a real list/tuple (YAML config), a JSON list string, a Python-repr list
    string (a list that was str()-ed upstream), or a comma-separated string (env
    vars). A comma-split is used only for plain strings, never for list syntax, so
    regexes such as ``a{1,2}`` survive when configured as a list.
    """
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        return [str(v).strip() for v in raw if str(v).strip()]
    text = str(raw).strip()
    if not text:
        return []
    if text.startswith("[") and text.endswith("]"):
        for loader in (json.loads, ast.literal_eval):
            try:
                loaded = loader(text)
            except (ValueError, SyntaxError, TypeError):
                continue
            if isinstance(loaded, (list, tuple)):
                return [str(v).strip() for v in loaded if str(v).strip()]
    try:
        loaded = json.loads(text)
    except ValueError:
        loaded = None
    if isinstance(loaded, str):
        return [loaded] if loaded.strip() else []
    return [part.strip() for part in text.split(",") if part.strip()]


def _now_iso() -> str:
    """Current timestamp in local ISO 8601 (e.g. ``2026-08-10T10:00:00+02:00``)."""
    return datetime.now(timezone.utc).astimezone().isoformat()


# ── Registry: Manifest Schema + Loader ───────────────────────────────


class BridgeManifest:
    """Parsed bridge manifest (``registry/<name>.yaml``).

    A manifest is the single source of truth for a bridge's identity: its
    presence in ``registry/`` means the bridge is registered, removing the
    file deregisters it. ``target_format`` declares which target shapes the
    bridge accepts (used by :meth:`accepts_target` as the basis for the
    routing check prepared in T-050; full fallback logic lands in T-053).
    """

    def __init__(
        self,
        name: str,
        service: str = "",
        host: str = "",
        target_format: Optional[list] = None,
        capabilities: Optional[list] = None,
        inbound_rules: Optional[dict] = None,
    ):
        self.name = name
        self.service = service or name
        self.host = host or ""
        self.target_format = list(target_format) if target_format else []
        self.capabilities = list(capabilities) if capabilities else []
        # T-183: manifest-declared ingest echo rules (drop-only). Defaults
        # to empty — a manifest without rules behaves exactly like before.
        self.inbound_rules = dict(inbound_rules) if inbound_rules else {}

    def __repr__(self) -> str:  # pragma: no cover - debug helper
        return (
            f"BridgeManifest(name={self.name!r}, service={self.service!r}, "
            f"host={self.host!r}, target_format={self.target_format!r}, "
            f"capabilities={self.capabilities!r})"
        )

    def accepts_target(self, target: str) -> bool:
        """Check a target against the bridge's declared target formats.

        With no ``target_format`` declared the bridge is permissive and
        accepts anything. Otherwise the target must match at least one of
        the declared formats:

        - ``email``  → target contains ``@``
        - ``phone``  → target contains at least one digit
        - ``chat_id``→ accepts any non-empty target (opaque chat id)
        """
        if not target:
            return False
        if not self.target_format:
            return True  # no declared constraint → accept anything
        if "email" in self.target_format and "@" in target:
            return True
        if "phone" in self.target_format and any(c.isdigit() for c in target):
            return True
        if "chat_id" in self.target_format:
            return True
        return False


def _safe_manifest_field(value: str, field: str) -> str:
    """Reject path traversal / separators in a manifest string field (T-072).

    Manifest fields like ``service`` are identifiers, not paths. A value
    with ``..`` or a path separator (``/``, ``\\\\``) could be used to name
    a bridge with a traversal string that later flows into filesystem
    construction (e.g. status/ or media/ paths built from the bridge name,
    or downstream tools that treat ``service`` as a path). Reject such
    values by raising ValueError so ``scan_registry`` skips the manifest.

    ``host`` is exempt (T-092): it is a network endpoint (``https://…``),
    never flows into filesystem path construction, and URL-legal values
    like ``https://cloud.example`` must not be rejected.
    """
    if not value:
        return value
    if field == "host":
        # URLs are legitimate values; only reject traversal components.
        if ".." in value:
            raise ValueError(
                f"Manifest field {field!r} must not contain traversal (got {value!r})"
            )
        return value
    # Reject any path separator or traversal component.
    if "/" in value or "\\" in value or ".." in value:
        raise ValueError(
            f"Manifest field {field!r} must not contain path separators or "
            f"traversal (got {value!r})"
        )
    return value


def load_manifest(data: dict) -> BridgeManifest:
    """Build a :class:`BridgeManifest` from a parsed YAML dict.

    Raises :class:`ValueError` if the manifest is missing a non-empty
    ``name`` (the only required field).
    """
    if not isinstance(data, dict):
        raise ValueError(f"Manifest must be a mapping, got {type(data).__name__}")
    name = str(data.get("name", "")).strip()
    if not name:
        raise ValueError("Manifest missing 'name'")

    def _as_list(key):
        val = data.get(key)
        if val is None:
            return []
        if isinstance(val, (list, tuple)):
            return [str(v) for v in val]
        # scalar → single-element list
        return [str(val)]

    def _as_inbound_rules(raw) -> dict:
        """Parse + validate manifest ``inbound_rules`` (T-183).

        Drop-only whitelist: unknown/misdirected keys are ignored with a
        warning (fail-permissive for shaping, never for authorization —
        there IS no authorization rule here, by design).
        """
        if raw is None:
            return {}
        if not isinstance(raw, dict):
            raise ValueError(
                f"Manifest 'inbound_rules' must be a mapping, got {type(raw).__name__}"
            )
        unknown = [k for k in raw.keys() if k not in INBOUND_RULE_KEYS]
        if unknown:
            logger.warning(
                "Manifest inbound_rules: unknown keys %s ignored "
                "(allowed: %s)", unknown, INBOUND_RULE_KEYS,
            )
        rules: dict = {}
        marker = str(raw.get("echo_marker", "") or "").strip()
        if marker:
            rules["echo_marker"] = marker
        drop_from = str(raw.get("drop_empty_from", "") or "").strip()
        if drop_from:
            rules["drop_empty_from"] = _safe_manifest_field(drop_from, "service")
        own = raw.get("drop_own_sender")
        if own is not None:
            if isinstance(own, (list, tuple)):
                ids = [str(s).strip() for s in own if str(s).strip()]
            else:
                text = str(own).strip()
                lower = text.lower()
                if lower in ("true", "1", "yes", "on"):
                    logger.warning(
                        "Manifest inbound_rules.drop_own_sender=%r has no "
                        "identity to compare against — declare the wrapper's "
                        "own sender id(s) as a list. Rule ignored.", own,
                    )
                    ids = []
                else:
                    ids = [text] if lower not in ("", "false", "none", "0", "no") else []
            if ids:
                rules["drop_own_sender"] = ids
        return rules

    return BridgeManifest(
        name=name,
        service=_safe_manifest_field(str(data.get("service", "")).strip(), "service"),
        host=_safe_manifest_field(str(data.get("host", "")).strip(), "host"),
        target_format=_as_list("target_format"),
        capabilities=_as_list("capabilities"),
        inbound_rules=_as_inbound_rules(data.get("inbound_rules")),
    )


def read_manifest(path: Path) -> BridgeManifest:
    """Read and parse a manifest YAML file from ``path``."""
    with open(path, "r", encoding="utf-8") as f:
        return load_manifest(yaml_mod.safe_load(f) or {})


def scan_registry(registry_dir: Path) -> dict:
    """Return ``{bridge_name: BridgeManifest}`` from ``*.yaml`` files in ``registry_dir``.

    Missing directory → empty dict. Bad manifests (unreadable, invalid) are
    skipped with a warning rather than aborting the whole scan, so one
    broken manifest cannot take down all bridges.
    """
    result: dict[str, BridgeManifest] = {}
    if not registry_dir.exists():
        return result
    for f in sorted(registry_dir.glob("*.yaml")):
        try:
            m = read_manifest(f)
        except (OSError, ValueError) as e:
            logger.warning("Bad manifest %s: %s", f, e)
            continue
        result[m.name] = m
    return result


def _qualified_user_id(bridge: str, user_id: str) -> str:
    """Return the bridge-qualified sender id (``<bridge>~<id>``), T-180.

    Mirrors the routable chat_id convention (T-056): a sender on the mail
    bridge becomes ``mail~sender@example.com``, an iMessage handle
    ``imsg~user@example.com``. This is what the gateway allowlist
    matches against, so operators can authorize per bridge. Already-qualified
    ids (and an empty bridge) pass through unchanged — idempotent.
    """
    uid = str(user_id or "")
    if not uid or not bridge or "~" in uid:
        return uid
    return f"{bridge}~{uid}"


class BridgeConfig:
    """Per-bridge configuration, with fallback to global defaults.

    ``global_extra`` carries env/config-driven options (mention patterns,
    allow-list, poll interval). The optional ``manifest`` carries the
    bridge's declared identity (service, target_format, capabilities) from
    its ``registry/<name>.yaml`` manifest.
    """

    def __init__(self, name: str, global_extra: dict, manifest: "BridgeManifest" = None):
        self.name = name
        self.manifest = manifest
        self.service = getattr(manifest, "service", None) if manifest else None
        self.target_format = list(getattr(manifest, "target_format", []) or []) if manifest else []
        bridge_key = f"bridge_{name}_"
        self.mention_patterns = self._get_opt(
            global_extra, bridge_key, "mention_patterns", "BRIDGE_MENTION_PATTERNS"
        )
        self.allowed_users = self._get_opt(
            global_extra, bridge_key, "allowed_users", "BRIDGE_ALLOWED_USERS"
        )
        self.allow_all = self._get_opt(
            global_extra, bridge_key, "allow_all", "BRIDGE_ALLOW_ALL_USERS"
        )
        self.poll_interval = self._get_opt(
            global_extra, bridge_key, "poll_interval", "BRIDGE_POLL_INTERVAL",
            fallback=str(DEFAULT_POLL_INTERVAL),
        )

    @staticmethod
    def _get_opt(extra: dict, prefix: str, key: str, env: str, fallback: str = "") -> str:
        """Check bridge-specific extra first, then global extra, then env, then fallback."""
        for candidate in (extra.get(f"{prefix}{key}"), extra.get(key)):
            if candidate is None:
                continue
            if isinstance(candidate, (list, tuple)):
                # Keep list structure: str() would yield a Python repr that later
                # parsing mis-splits ("['(?i)@hermes'" -> invalid regex).
                return json.dumps([str(v) for v in candidate])
            return str(candidate)
        return os.getenv(env, fallback).strip()

    def is_user_allowed(self, user_id: str) -> bool:
        """Check if a user is allowed on this bridge.

        T-182 (teknium review on PR #165859, 2026-12-08): match semantics
        aligned with the core gateway gate (``authz_mixin._principal_matches_allowlist``)
        — a **qualified** entry (``<bridge>~<sender>``) authorizes only the
        identical qualified id on that bridge; a **bare** entry keeps the
        legacy tolerance and matches its sender on any bridge. Callers pass
        the qualified form (``_qualified_user_id(bridge, sender)``).
        """
        if self.allow_all.lower() in ("true", "1", "yes"):
            return True
        entries = {str(e).strip() for e in _parse_list_option(self.allowed_users) if str(e).strip()}
        if not entries:
            return False
        candidate = str(user_id or "").strip()
        if not candidate:
            return False
        if candidate in entries:
            return True
        bare = candidate.split("~", 1)[1] if "~" in candidate else candidate
        # Only BARE entries may match across bridges (legacy tolerance);
        # a qualified entry binds its sender to its own bridge.
        return any(e == bare for e in entries if "~" not in e)


class BridgeAdapter(BasePlatformAdapter):
    """Gateway platform adapter that polls JSON files from a bridge directory.

    Directory structure::

        <bridge_dir>/
        ├── inbox/<bridge>/       ← written by external service, read by adapter
        ├── outbox/<bridge>/      ← written by adapter, read by external service
        ├── status/<bridge>/      ← written by external service, read by adapter
        └── media/
            ├── <bridge>/incoming/  ← incoming attachments
            └── <bridge>/outgoing/  ← outgoing attachments

    Attachment paths in JSON are **relative** to ``<bridge_dir>``. Both the
    adapter and the wrapper resolve them to absolute paths when reading.
    """

    SUPPORTS_MESSAGE_EDITING = False
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    splits_long_messages = True

    # Identity-claim confirm: a wrong-code counter that invalidates the
    # claim after N attempts (review finding 2026-08-10 — brute-force guard).
    IDENTITY_CONFIRM_MAX_ATTEMPTS = 5

    def __init__(self, config: PlatformConfig):
        platform = Platform("bridge-adapter")
        super().__init__(config, platform)
        self.platform = platform
        extra = config.extra or {}
        self._extra = extra

        # Bridge directory
        bridge_dir = (
            extra.get("bridge_dir")
            or os.getenv("BRIDGE_DIR", "")
        ).strip()
        self._bridge_dir = Path(bridge_dir) if bridge_dir else None

        # Polling interval (global default)
        try:
            self._poll_interval = float(
                extra.get("poll_interval")
                or os.getenv("BRIDGE_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL))
            )
        except (ValueError, TypeError):
            self._poll_interval = DEFAULT_POLL_INTERVAL

        # Bridges to monitor (populated dynamically from registry/)
        self._bridges: list[str] = list(extra.get("bridges", []) or [])
        self._bridge_configs: dict[str, BridgeConfig] = {}
        self._manifests: dict[str, BridgeManifest] = {}

        # a2a digest states (T-061E): adaptive coalesce OUTSIDE unified
        # threads — their own state file, loaded lazily on first access.
        self._a2a_digest_states: Optional[dict] = None

        # a2a pending bundles (T-061F): crash-safe outbox for digest bundles —
        # persisted before dispatch, removed after successful hand-off.
        self._a2a_pending: Optional[list] = None

        # Registry directory (single source of truth for bridge identity)
        self._registry_dir = (
            self._bridge_dir / REGISTRY_DIR_NAME if self._bridge_dir else None
        )

        # Internal state
        self._poll_task: Optional[asyncio.Task] = None
        self._cleanup_task: Optional[asyncio.Task] = None
        self._status_task: Optional[asyncio.Task] = None
        self._registry_task: Optional[asyncio.Task] = None
        self._buffer_flush_task: Optional[asyncio.Task] = None
        self._running = False
        self._seen_files: set[str] = set()
        self._parse_failures: dict[str, int] = {}  # T-098 quarantine counter
        self._reaction_handler: Optional[callable] = None

        # Unified threads (T-058): {name → thread dict} loaded from disk.
        self._unified_threads: dict[str, dict] = {}

        # Reply map (T-060): gateway_msg_id → {bridge, local_msg_id}.
        # Lets reply chains resolve across bridges (the gateway msg id is
        # bridge-agnostic, the local id is bridge-specific).
        self._reply_map: dict[str, dict] = {}

        # Inbound dedup (T-100): {bridge~local_id → {ts}} of dispatched ids.
        self._dedup_map: dict[str, dict] = {}

        # Identity map (T-062): canonical person → [alias, ...]. Maps a
        # bridge-local user_id to a canonical identity so the same person
        # appearing on two bridges is treated as one member.
        self._identity_map: dict[str, list] = {}

        # Active thread per canonical person (T-064): {person → thread_name}.
        # Set by ``/unified switch <name>``; the inbound mapper falls back
        # to it so a user's messages route to their active thread even when
        # ``_find_unified_for_member`` finds no membership match.
        self._active_threads: dict[str, str] = {}

        # Paused unified threads (T-068): {person → {thread_name}}. Set by
        # ``/unified exit`` to stop routing a member chat into its unified
        # thread (the user stays a member but writes a normal DM with the
        # agent). Cleared by ``/unified switch`` / ``join``.
        self._paused_threads: dict[str, set[str]] = {}

        # Pending identity claims (T-065): {claim_id → {code, source, target,
        # expires}}. A ``/unified identity claim <bridge>~<target>`` creates an
        # entry and sends a code to the target bridge; ``/unified identity
        # confirm <code>`` from the target merges the two identities.
        self._pending_claims: dict[str, dict] = {}

        # Display names per canonical person (T-065): {person → display_name}.
        # Set by ``/unified set username <name>``; the status command shows it
        # alongside the person's addresses.
        self._usernames: dict[str, str] = {}

        # Agent handle (T-066): the handle the agent uses in unified threads.
        # Defaults to "hermes"; configurable via config.extra["agent_handle"]
        # or BRIDGE_AGENT_HANDLE. Shown in relay messages and the routing
        # context so the agent has one consistent identity across bridges.
        self._agent_handle = (
            extra.get("agent_handle")
            or os.getenv("BRIDGE_AGENT_HANDLE", "hermes")
        ).strip() or "hermes"

    # ── Lifecycle ────────────────────────────────────────────────────

    async def connect(self, **kwargs) -> bool:
        """Start polling inbox directories.

        Bridges are discovered from ``registry/<name>.yaml`` manifests —
        presence = registered, ``rm`` = unregistered. An initial
        :meth:`_reconcile_registry` runs synchronously so the first poll
        cycle sees all registered bridges, then a background
        :meth:`_registry_loop` picks up manifests added/removed at runtime.
        Returns ``False`` if no bridge directory exists or no bridges are
        registered yet (the latter is not fatal in itself, but there is
        nothing to poll).
        """
        if not self._bridge_dir or not self._bridge_dir.exists():
            logger.error("Bridge directory does not exist: %s", self._bridge_dir)
            return False

        self._ensure_media_dirs()

        # Registry-based discovery (replaces the old one-shot inbox scan).
        self._reconcile_registry_sync()

        # Load persisted unified threads (T-058) so the inbound mapper and
        # multicast sender see the same view across restarts.
        self._load_unified_threads()

        # Load the reply map (T-060) so cross-bridge reply chains resolve
        # across restarts.
        self._load_reply_map()

        # Load the inbound dedup map (T-100) so a crash between dispatch
        # and unlink can't re-dispatch a wrapper-id-carrying message
        # across a restart.
        self._load_dedup_map()

        # Load the identity map (T-062) so member dedup works across
        # restarts.
        self._load_identity_map()

        # Load the active_thread map (T-064) so /unified switch persists
        # across restarts.
        self._load_active_threads()

        # Load paused threads (T-068) so /unified exit persists across
        # restarts.
        self._load_paused_threads()

        # Load pending identity claims (T-065) so an in-flight challenge-
        # response survives an adapter restart.
        self._load_pending_claims()

        # Load usernames (T-065) so /unified set username persists across
        # restarts.
        self._load_usernames()

        # Load a2a digest states (T-061E) so an open coalesce window and
        # its buffered series survive an adapter restart.
        self._load_a2a_digest_states()

        # Whether or not any bridges are registered yet, the adapter boots
        # and the registry loop keeps watching for manifests to appear at
        # runtime. Zero bridges now is NOT a failure — the new registry
        # design is "wait for manifests", not a one-shot scan.
        self._running = True
        self._registry_task = asyncio.create_task(self._registry_loop())
        self._poll_task = asyncio.create_task(self._poll_loop())
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
        self._status_task = asyncio.create_task(self._status_loop())
        # T-183 P2: ONE flush task for all adaptive buffers (merged from
        # the silent flush loop and the a2a flush loop).
        self._buffer_flush_task = asyncio.create_task(self._buffer_flush_loop())
        self._mark_connected()

        if not self._bridges:
            logger.warning(
                "No bridges registered in %s — adapter running, waiting for manifests",
                self._registry_dir,
            )
        else:
            logger.info(
                "Bridge adapter connected — %d bridge(s) from registry, polling %s every %.1fs",
                len(self._bridges),
                self._bridge_dir,
                self._poll_interval,
            )
        return True

    async def disconnect(self) -> None:
        """Stop polling and cleanup tasks."""
        self._running = False
        for task in (
            self._poll_task,
            self._cleanup_task,
            self._status_task,
            self._registry_task,
            self._buffer_flush_task,
        ):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._poll_task = None
        self._cleanup_task = None
        self._status_task = None
        self._registry_task = None
        self._buffer_flush_task = None
        self._mark_disconnected()
        logger.info("Bridge adapter disconnected")

    # ── Registry: runtime discovery ────────────────────────────────────

    async def _registry_loop(self) -> None:
        """Periodically scan ``registry/`` and reconcile bridges.

        New manifests → register (create dirs, add to ``_bridges``).
        Removed manifests → unregister (cleanup dirs, drop from ``_bridges``).
        The poll/status/cleanup loops iterate over ``self._bridges`` directly,
        so changes here take effect on their next cycle without a restart.
        """
        while self._running:
            try:
                await self._reconcile_registry()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Registry reconcile error: %s", e)
            await asyncio.sleep(REGISTRY_POLL_INTERVAL)

    async def _reconcile_registry(self) -> None:
        """Async wrapper around :meth:`_reconcile_registry_sync`.

        Kept async so the registry loop can ``await`` it; the work itself is
        synchronous (file I/O + in-memory bookkeeping).
        """
        self._reconcile_registry_sync()

    def _reconcile_registry_sync(self) -> None:
        """Diff the current registry against ``self._bridges`` and apply changes."""
        if not self._registry_dir:
            return
        manifests = scan_registry(self._registry_dir)

        # New bridges: register any manifest not yet known.
        for name, m in manifests.items():
            if name not in self._bridges:
                self._register_bridge(name, m)
                logger.info("Bridge '%s' registered (registry)", name)

        # Removed bridges: drop any known bridge no longer in the registry.
        for name in list(self._bridges):
            if name not in manifests:
                self._unregister_bridge(name)
                logger.info("Bridge '%s' unregistered (registry rm)", name)

    def _register_bridge(self, name: str, manifest: BridgeManifest) -> None:
        """Register a new bridge: track it and create its directory tree."""
        self._bridges.append(name)
        self._manifests[name] = manifest
        self._bridge_configs[name] = BridgeConfig(name, self._extra, manifest=manifest)
        if not self._bridge_dir:
            return
        # Create the per-bridge directory tree so the next poll cycle can
        # use it immediately. inbox/outbox are created on demand by the
        # wrapper/adapter, but pre-creating avoids first-cycle races.
        (self._bridge_dir / "inbox" / name).mkdir(parents=True, exist_ok=True)
        (self._bridge_dir / "outbox" / name).mkdir(parents=True, exist_ok=True)
        (self._bridge_dir / "status" / name).mkdir(parents=True, exist_ok=True)
        (self._bridge_dir / "media" / name / "incoming").mkdir(parents=True, exist_ok=True)
        (self._bridge_dir / "media" / name / "outgoing").mkdir(parents=True, exist_ok=True)

    def _unregister_bridge(self, name: str) -> None:
        """Unregister a bridge: drop it and clean up its status/media dirs.

        inbox/outbox are left in place (they may still contain in-flight
        files the wrapper needs to drain); only status/ and media/ are
        removed, since a re-registration would recreate them anyway.
        """
        if name in self._bridges:
            self._bridges.remove(name)
        self._manifests.pop(name, None)
        self._bridge_configs.pop(name, None)
        if not self._bridge_dir:
            return
        for sub in ("status", "media"):
            d = self._bridge_dir / sub / name
            if d.exists():
                shutil.rmtree(d, ignore_errors=True)

    # ── Unified threads (T-058) ────────────────────────────────────────

    UNIFIED_MODES = ("participant", "reactive", "off", "silent", "protokoll")

    def _unified_path(self) -> Path:
        """Path to the unified_threads.json persistence file."""
        return self._bridge_dir / "unified_threads.json" if self._bridge_dir else Path()

    def _load_unified_threads(self) -> None:
        """Load unified threads from ``unified_threads.json`` (best-effort).

        Missing or unreadable files reset ``_unified_threads`` to an empty
        dict so the adapter keeps running instead of crashing on a bad file.
        """
        self._unified_threads = {}
        p = self._unified_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._unified_threads = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad unified_threads.json: %s", e)

    def _save_unified_threads(self) -> None:
        """Persist unified threads to ``unified_threads.json``.

        Atomic write (temp file + rename) so a concurrent write from another
        bridge can't leave a truncated/corrupt file. The adapter is a single
        asyncio loop, but the poll loop and command handlers interleave, and
        two bridges can dispatch near-simultaneously — a plain ``write_text``
        would risk a torn write. (Review finding 2026-08-10.)
        """
        p = self._unified_path()
        if not p:
            return
        self._atomic_write_json(p, self._unified_threads)

    # ── Reply map (T-060) ────────────────────────────────────────────────

    # T-078: entries older than the TTL are pruned on save so the map
    # doesn't grow unbounded (each inbound appends, each save rewrites the
    # whole file → O(n²) over time). A hard cap drops the oldest entries
    # if the map still exceeds CAP after pruning (second safety net).
    REPLY_MAP_TTL = 7 * 86400  # 7 days
    REPLY_MAP_CAP = 5000

    # T-100: inbound dedup. The delivery contract is at-least-once: a crash
    # between ``handle_message`` and ``_unlink_inbox_file`` leaves the file
    # on disk and it is dispatched again on the next poll (or after a
    # restart — ``_seen_files`` is in-memory). Wrappers that carry a stable
    # per-message id (``id``/``message_id``) let the adapter close that gap:
    # seen ids are recorded here and duplicates are dropped before dispatch.
    DEDUP_TTL = 7 * 86400  # 7 days
    DEDUP_CAP = 5000

    def _dedup_map_path(self) -> Path:
        """Path to the ``dedup_map.json`` persistence file."""
        return self._bridge_dir / "dedup_map.json" if self._bridge_dir else Path()

    def _load_dedup_map(self) -> None:
        """Load seen inbound message ids from ``dedup_map.json`` (best-effort)."""
        self._dedup_map: dict[str, dict] = {}
        p = self._dedup_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._dedup_map = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad dedup_map.json: %s", e)

    def _record_dispatched_id(self, bridge: str, local_id: str) -> None:
        """Record a dispatched inbound message id (T-100), with TTL prune.

        Mirrors the reply-map persistence pattern: prune entries older than
        ``DEDUP_TTL`` on save, hard cap as second safety net. The dedup key
        is ``bridge~local_id`` — local ids are only unique per bridge.
        """
        if not local_id:
            return
        self._record_seen_key(f"{bridge}~{local_id}")

    def _record_seen_key(self, raw_key: str) -> None:
        """Record one seen-dedup key with TTL prune + cap + persist.

        Shared ledger writer for both namespaces in ``dedup_map.json``
        (T-100: ``bridge~local_id``; T-274: ``dk~<dedupe_key>``).
        """
        now = time.time()
        ttl = self.DEDUP_TTL
        pruned = {
            k: v for k, v in self._dedup_map.items()
            if now - float(v.get("ts", 0)) < ttl
        }
        pruned[raw_key] = {"ts": now}
        cap = self.DEDUP_CAP
        if len(pruned) > cap:
            kept = sorted(
                pruned.items(),
                key=lambda kv: float(kv[1].get("ts", 0)),
                reverse=True,
            )[:cap]
            pruned = dict(kept)
        self._dedup_map = pruned
        p = self._dedup_map_path()
        if p:
            self._atomic_write_json(p, self._dedup_map)

    def _is_duplicate(self, bridge: str, data: dict) -> bool:
        """True if this inbound message was already dispatched (T-100).

        Only messages carrying a wrapper-provided stable id (``id`` or
        ``message_id``) can be deduped; without one the adapter stays
        at-least-once (dispatch, then unlink) exactly as before.
        """
        local_id = data.get("id") or data.get("message_id") or ""
        if not local_id:
            return False
        key = f"{bridge}~{local_id}"
        if key in self._dedup_map:
            return True
        return False

    # ── Mirror dedupe_key (T-274 P2) ─────────────────────────────────
    #
    # Unified-thread mirror copies identify the LOGICAL message they carry
    # via ``metadata.dedupe_key`` instead of the transport-local id. a2a
    # wrappers mint a fresh request/file id per hop, so a copy that loops
    # back through the relay chain carries a NEW ``id`` every hop (the live
    # P2 finding: triple-mirrored messages in a thread whose members are all
    # a2a peers). The dedupe_key is minted once by the FIRST dispatch of the
    # logical message and propagated verbatim by every mirror; a copy coming
    # back with a seen key is dropped before any turn or relay. Keys live in
    # the same ``dedup_map.json`` ledger as T-100, namespaced ``dk~``.
    DEDUP_KEY_PREFIX = "dk~"

    @staticmethod
    def _mint_dedupe_key(gateway_msg_id: str) -> str:
        """Stable per-dispatch identity: hash of the gateway_msg_id."""
        digest = hashlib.sha256(str(gateway_msg_id).encode("utf-8")).hexdigest()
        return f"bdk1-{digest[:16]}"

    @staticmethod
    def _inbound_dedupe_key(data: dict) -> str:
        """Extract ``metadata.dedupe_key`` from an inbound inbox JSON (or '')."""
        meta = data.get("metadata")
        if isinstance(meta, dict):
            key = meta.get("dedupe_key")
            if isinstance(key, str) and key.strip():
                return key.strip()
        return ""

    def _is_seen_dedupe_key(self, key: str) -> bool:
        """True if this dedupe_key was already dispatched (T-274 P2)."""
        return bool(key) and (self.DEDUP_KEY_PREFIX + key) in self._dedup_map

    def _record_dedupe_key(self, key: str) -> None:
        """Record a dedupe_key in the persisted ledger (T-274 P2)."""
        if not key:
            return
        self._record_seen_key(self.DEDUP_KEY_PREFIX + key)

    # ── Deliver receipts (T-274 P5) ──────────────────────────────────
    #
    # Every inbound MESSAGE path either dispatches a turn or drops. The
    # outcome is returned by ``_process_incoming`` and appended to
    # ``delivery_receipts/<bridge>.jsonl`` so the wrapper side can read
    # back what happened to a message: regular turn →
    # ``delivered_to_agent: true`` (``drop_reason`` null); every adapter-
    # level drop → ``false`` plus a ``drop_reason``.
    #
    # Receipt reasons (T-274 P5): dedupe_key_seen | duplicate_id |
    # missing_sender | mode_reactive_no_mention | mode_off |
    # silent_buffered | protokoll_collected | a2a_digest_buffered |
    # adaptive_digest_buffered | adaptive_frequency_buffered |
    # group_no_mention. Reactions and /unified commands have their own
    # reply/ack semantics → no receipt (documented, returns None).
    DELIVERY_RECEIPT_CAP = 500

    def delivery_receipts_path(self, bridge: str) -> Path:
        """Path to the per-bridge delivery receipt JSONL file."""
        return (
            self._bridge_dir / "delivery_receipts" / f"{bridge}.jsonl"
            if self._bridge_dir else Path()
        )

    def _write_delivery_receipt(
        self, bridge: str, data: dict, filepath: Path, *,
        delivered: bool, reason: Optional[str] = None,
        dedupe_key: str = "",
    ) -> dict:
        """Append one receipt line to ``delivery_receipts/<bridge>.jsonl``.

        Best-effort (a receipt failure must never break dispatch) and
        bounded (keeps the last ``DELIVERY_RECEIPT_CAP`` lines). Returns
        the receipt dict — this is the Task-Result shape the wrapper side
        (and callers of ``_process_incoming``) see.
        """
        receipt = {
            "ts": _now_iso(),
            "bridge": bridge,
            "file": filepath.name,
            "message_id": data.get("id") or data.get("message_id") or "",
            "dedupe_key": dedupe_key or self._inbound_dedupe_key(data),
            "delivered_to_agent": bool(delivered),
            "drop_reason": reason,
        }
        p = self.delivery_receipts_path(bridge)
        if p:
            lines: list[str] = []
            try:
                if p.exists():
                    lines = p.read_text("utf-8").splitlines()
            except OSError:
                lines = []
            lines.append(json.dumps(receipt, ensure_ascii=False))
            del lines[:-self.DELIVERY_RECEIPT_CAP]
            try:
                p.parent.mkdir(parents=True, exist_ok=True)
                tmp = p.with_suffix(".jsonl.tmp")
                tmp.write_text(
                    "\n".join(lines) + "\n", encoding="utf-8")
                os.replace(tmp, p)
            except OSError as e:
                logger.warning(
                    "Delivery receipt write failed for %s: %s", p, e)
        return receipt

    def _reply_map_path(self) -> Path:
        """Path to the ``reply_map.json`` persistence file."""
        return self._bridge_dir / "reply_map.json" if self._bridge_dir else Path()

    def _load_reply_map(self) -> None:
        """Load the gateway→local reply map from ``reply_map.json`` (best-effort).

        Missing or unreadable files reset ``_reply_map`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._reply_map = {}
        p = self._reply_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._reply_map = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad reply_map.json: %s", e)

    def _save_reply_map(self) -> None:
        """Persist the reply map to ``reply_map.json`` (atomic write).

        T-078: prune entries older than ``REPLY_MAP_TTL`` (default 7 days)
        so the map doesn't grow unbounded — each inbound appends an entry
        and each save rewrites the whole file, so an unbounded map is
        O(n²) over time. A hard cap (``REPLY_MAP_CAP``) drops the oldest
        entries if the map still exceeds the cap after pruning (defence
        in depth: a flood of inbound within the TTL can't exhaust memory).
        """
        p = self._reply_map_path()
        if not p:
            return
        now = time.time()
        ttl = self.REPLY_MAP_TTL
        # T-078: prune entries older than the TTL. Entries without a ``ts``
        # stamp (legacy data written before T-078) are kept as-is — pruning
        # them would silently drop pre-existing reply chains. New inbound
        # registrations always stamp ``ts`` (see _process_incoming).
        pruned = {
            k: v for k, v in self._reply_map.items()
            if "ts" not in v or now - float(v.get("ts", 0)) < ttl
        }
        # Hard cap: if still over the limit, keep the newest CAP entries.
        cap = self.REPLY_MAP_CAP
        if len(pruned) > cap:
            kept = sorted(
                pruned.items(),
                key=lambda kv: float(kv[1].get("ts", 0)),
                reverse=True,
            )[:cap]
            pruned = dict(kept)
        self._reply_map = pruned
        self._atomic_write_json(p, self._reply_map)

    def _atomic_write_json(self, path: Path, data: dict) -> None:
        """Write a JSON dict atomically: temp file + rename.

        ``os.replace`` is atomic on POSIX — a concurrent reader sees either
        the old or the new file, never a torn write. This guards the three
        mutating persistence files (unified_threads/reply_map/identity_map)
        against near-simultaneous writes from multiple bridges.

        T-079: the temp name includes a uuid component so two concurrent
        bridges writing the same persistence file never collide on a shared
        ``<path>.tmp`` path (the old predictable suffix meant a second write
        could ``os.replace`` over the first writer's temp, or the losing
        writer could unlink the winner's temp in its error path).
        """
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(data, ensure_ascii=False, indent=2), "utf-8"
            )
            os.replace(tmp, path)
        except OSError as e:
            logger.error("Failed to save %s: %s", path, e)
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def _resolve_reply_to(self, reply_to: Optional[str]) -> Optional[str]:
        """Resolve a gateway_msg_id reply_to to the bridge-local id (T-060).

        If ``reply_to`` is a known gateway_msg_id in the reply map, return
        the stored ``local_msg_id`` (the bridge-local message id the wrapper
        understands). Otherwise return ``reply_to`` unchanged so
        bridge-local reply chains still work transparently.
        """
        if reply_to and reply_to in self._reply_map:
            return self._reply_map[reply_to]["local_msg_id"]
        return reply_to

    # ── Identity map (T-062) ─────────────────────────────────────────────

    def _identity_map_path(self) -> Path:
        """Path to the ``identity_map.json`` persistence file."""
        return self._bridge_dir / "identity_map.json" if self._bridge_dir else Path()

    def _load_identity_map(self) -> None:
        """Load the identity map from ``identity_map.json`` (best-effort).

        Supports two shapes (T-063 widened the structure):

        * legacy: ``{canonical_person: [alias, ...]}``
        * current: ``{canonical_person: {"aliases": [...], "wrappers": {wrapper: alias}}}``

        Missing or unreadable files reset ``_identity_map`` to an empty dict.
        """
        self._identity_map = {}
        p = self._identity_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._identity_map = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad identity_map.json: %s", e)

    def _save_identity_map(self) -> None:
        """Persist the identity map to ``identity_map.json`` (atomic write).

        The identity map was historically hand-edited; T-065 now also writes
        it programmatically (identity-claim confirm merges a new alias into
        a person's entry). The atomic write guards against torn writes from
        concurrent bridges.
        """
        p = self._identity_map_path()
        if not p:
            return
        self._atomic_write_json(p, self._identity_map)

    def _resolve_identity(self, wrapper_or_user_id: str, user_id: str | None = None) -> str:
        """Map a ``(wrapper, user_id)`` pair to a canonical person (T-062/063).

        The identity map maps a person to their aliases AND which wrapper
        each alias belongs to. A ``(wrapper, user_id)`` pair matches if the
        wrapper's declared alias equals ``user_id``, OR the ``user_id`` is a
        bare alias (no wrapper declared). This prevents merging two people
        who happen to share an alias on different wrappers.

        Backwards compatible: called with a single ``user_id`` argument it
        falls back to a plain alias match (legacy callers + old map shape).
        Returns ``user_id`` itself if unknown (unrecognized identities pass
        through unchanged).
        """
        # Backwards-compat: 1-arg form → plain alias match against any map shape.
        if user_id is None:
            w = None
            uid = wrapper_or_user_id
        else:
            w = wrapper_or_user_id
            uid = user_id
        for person, entry in self._identity_map.items():
            if isinstance(entry, dict):
                wrappers = entry.get("wrappers", {})
                aliases = entry.get("aliases", [])
                if w is not None and wrappers.get(w) == uid:
                    return person
                if uid in aliases:
                    return person
            else:
                # legacy: bare list of aliases
                if uid in entry:
                    return person
        return uid  # unknown → itself

    def _resolve_unified_handle(self, bridge: str, user_id: str) -> str:
        """Resolve a user's unified-thread handle (T-066).

        Returns ``unified~<username>`` when a display name is set (T-065),
        else falls back to the raw identity ``unified~<user_id>``. This is the
        handle shown in relay messages and the routing context — the thread is
        decoupled from raw bridge identities.
        """
        person = self._resolve_identity(bridge, user_id)
        name = self._usernames.get(person)
        if name:
            return f"unified~{name}"
        return f"unified~{user_id}"

    def _find_unified_for_member(self, bridge: str, chat_id: str) -> Optional[str]:
        """Return the unified thread name ``{bridge}:{chat_id}`` belongs to.

        A member is identified by the key ``{bridge}:{chat_id}`` in a
        thread's ``members`` dict, OR — after T-062 dedup — by an entry in
        a member's ``addresses`` array (the same person joining from a
        second bridge is merged into the existing member rather than
        added as a new one). Returns the first matching thread name (or
        ``None`` if not a member of any thread).
        """
        key = f"{bridge}:{chat_id}"
        for name, thread in self._unified_threads.items():
            members = thread.get("members", {})
            if key in members:
                return name
            # T-062: a merged member keeps its primary key, but additional
            # bridge addresses live in its ``addresses`` array. A message
            # from any of them must still map to this thread.
            for m in members.values():
                for addr in m.get("addresses", []):
                    if addr.get("bridge") == bridge and addr.get("chat_id") == chat_id:
                        return name
        return None

    # ── Active thread (T-064) ──────────────────────────────────────────────

    def _active_threads_path(self) -> Path:
        """Path to the ``active_threads.json`` persistence file."""
        return self._bridge_dir / "active_threads.json" if self._bridge_dir else Path()

    def _load_active_threads(self) -> None:
        """Load the active_thread map from ``active_threads.json`` (best-effort).

        Missing or unreadable files reset ``_active_threads`` to an empty
        dict so the adapter keeps running instead of crashing on a bad file.
        """
        self._active_threads = {}
        p = self._active_threads_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._active_threads = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad active_threads.json: %s", e)

    def _save_active_threads(self) -> None:
        """Persist the active_thread map to ``active_threads.json`` (atomic write)."""
        p = self._active_threads_path()
        if not p:
            return
        self._atomic_write_json(p, self._active_threads)

    # ── Paused threads (T-068) ─────────────────────────────────────────────

    def _paused_threads_path(self) -> Path:
        """Path to the ``paused_threads.json`` persistence file."""
        return self._bridge_dir / "paused_threads.json" if self._bridge_dir else Path()

    def _load_paused_threads(self) -> None:
        """Load paused threads from ``paused_threads.json`` (best-effort)."""
        self._paused_threads = {}
        p = self._paused_threads_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._paused_threads = {
                    k: set(v) if isinstance(v, list) else set()
                    for k, v in data.items()
                }
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad paused_threads.json: %s", e)

    def _save_paused_threads(self) -> None:
        """Persist paused threads to ``paused_threads.json`` (atomic write)."""
        p = self._paused_threads_path()
        if not p:
            return
        serializable = {k: sorted(v) for k, v in self._paused_threads.items()}
        self._atomic_write_json(p, serializable)

    # ── Pending claims (T-065) ──────────────────────────────────────────────

    def _pending_claims_path(self) -> Path:
        """Path to the ``pending_claims.json`` persistence file."""
        return self._bridge_dir / "pending_claims.json" if self._bridge_dir else Path()

    def _load_pending_claims(self) -> None:
        """Load pending identity claims from ``pending_claims.json`` (best-effort).

        Missing or unreadable files reset ``_pending_claims`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._pending_claims = {}
        p = self._pending_claims_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._pending_claims = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad pending_claims.json: %s", e)

    def _save_pending_claims(self) -> None:
        """Persist pending identity claims to ``pending_claims.json`` (atomic write)."""
        p = self._pending_claims_path()
        if not p:
            return
        self._atomic_write_json(p, self._pending_claims)

    # ── Usernames (T-065) ──────────────────────────────────────────────────

    def _usernames_path(self) -> Path:
        """Path to the ``usernames.json`` persistence file."""
        return self._bridge_dir / "usernames.json" if self._bridge_dir else Path()

    def _load_usernames(self) -> None:
        """Load display names from ``usernames.json`` (best-effort).

        Missing or unreadable files reset ``_usernames`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._usernames = {}
        p = self._usernames_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._usernames = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad usernames.json: %s", e)

    def _save_usernames(self) -> None:
        """Persist display names to ``usernames.json`` (atomic write)."""
        p = self._usernames_path()
        if not p:
            return
        self._atomic_write_json(p, self._usernames)

    @staticmethod
    def _unified_member_key(bridge: str, data: dict) -> str:
        """Build the member key ``{bridge}:{chat_id}`` for a ``/unified`` cmd."""
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        return f"{bridge}:{chat_id}"

    def _unified_member_record(self, bridge: str, data: dict) -> dict:
        """Build a member record (for storage in ``members``).

        Includes a ``person`` field — the canonical identity from the
        identity map (T-062) — and an ``addresses`` array (initially
        containing just this bridge's address) so a second join from
        another bridge can merge into the same member instead of
        creating a duplicate.
        """
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        user_id = data.get("sender", "")
        return {
            "bridge": bridge,
            "chat_id": chat_id,
            "user_id": user_id,
            "user_name": data.get("sender_name") or user_id,
            "person": self._resolve_identity(bridge, user_id),
            "joined_at": _now_iso(),
            "addresses": [{"bridge": bridge, "chat_id": chat_id, "user_id": user_id}],
        }

    async def _relay_to_other_members(
        self, unified_name: str, source_bridge: str, sender_name: str, text: str,
        dedupe_key: str = "",
    ) -> None:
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

        Each copy carries ``metadata.dedupe_key`` (T-274 P2): the LOGICAL
        message identity, stable across hops. When the copy loops back into
        an inbox through a wrapper chain, ``_process_incoming`` drops it
        against the persisted ``dk~`` ledger.
        """
        thread = self._unified_threads.get(unified_name)
        if not thread:
            return
        members = thread.get("members", {})
        # Collect the target addresses: every member bridge except the
        # source. Each member contributes its primary (bridge, chat_id) plus
        # any additional addresses it merged in (T-062).
        targets: set[tuple[str, str]] = set()
        for m in members.values():
            addrs = [(m.get("bridge"), m.get("chat_id"))]
            for addr in m.get("addresses", []):
                addrs.append((addr.get("bridge"), addr.get("chat_id")))
            for mb, mc in addrs:
                if mb and mc and mb != source_bridge:
                    targets.add((mb, mc))
        if not targets:
            return
        relay_text = f"[{sender_name}] {text}"
        meta = {"dedupe_key": dedupe_key} if dedupe_key else None
        for mb, mc in targets:
            await self._write_outbox(
                mb, f"{mb}~{mc}", text=relay_text, metadata=meta,
            )

    async def _send_reply(self, bridge: str, data: dict, message: str) -> None:
        """Write an outbox reply to the sender of a ``/unified`` command.

        Uses the ``~``-addressed routable form so the wrapper on the other
        end can route it back to the originating chat.
        """
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        target = f"{bridge}~{chat_id}"
        await self._write_outbox(bridge, target, text=message)

    # ── /unified command handlers ────────────────────────────────────

    async def _handle_unified_command(
        self, bridge: str, data: dict, filepath: Path
    ) -> None:
        """Parse and dispatch a ``/unified`` command from an inbox message."""
        parts = (data.get("text", "") or "").split()
        # parts[0] == "/unified"
        sub = parts[1] if len(parts) > 1 else "help"
        args = parts[2:]

        # T-087: the dispatch dict is the single dispatch mechanism — every
        # subcommand maps to a ``_run_*`` wrapper with the uniform
        # (bridge, data, args) -> str signature, so argument parsing and the
        # exact usage strings live in one place per subcommand and can no
        # longer drift between two dispatch sites.
        dispatch = {
            "help": self._run_help,
            "create": self._run_create,
            "status": self._run_status,
            "join": self._run_join,
            "leave": self._run_leave,
            "exit": self._run_exit,
            "members": self._run_members,
            "mode": self._run_mode,
            "switch": self._run_switch,
            "send": self._run_send,
            "identity": self._run_identity,
            "set": self._run_set,
            "protokoll": self._run_protokoll,
        }
        handler = dispatch.get(sub)
        if handler is None:
            await self._send_reply(
                bridge, data,
                f"Unknown /unified command '{sub}'. Try /unified help.",
            )
        else:
            await self._send_reply(bridge, data, await handler(bridge, data, args))

        # Remove the processed inbox file.
        self._unlink_inbox_file(filepath)

    # ── /unified subcommand wrappers (T-087) ─────────────────────────
    #
    # One wrapper per subcommand with the uniform signature
    # (bridge, data, args) -> str. Each owns its argument parsing and the
    # exact usage strings; sync _cmd_* results are returned directly (an
    # async wrapper returning a str is awaited to a str by the caller).

    async def _run_help(self, bridge: str, data: dict, args: list) -> str:
        return self._unified_help_text()

    async def _run_create(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified create <name>"
        return self._cmd_unified_create(bridge, data, name)

    async def _run_status(self, bridge: str, data: dict, args: list) -> str:
        return self._cmd_unified_status(bridge, data)

    async def _run_join(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified join <name>"
        return self._cmd_unified_join(bridge, data, name)

    async def _run_leave(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified leave <name>"
        return self._cmd_unified_leave(bridge, data, name)

    async def _run_exit(self, bridge: str, data: dict, args: list) -> str:
        return self._cmd_unified_exit(bridge, data)

    async def _run_members(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified members <name>"
        return self._cmd_unified_members(bridge, data, name)

    async def _run_mode(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        mode = args[1] if len(args) > 1 else ""
        if not name or not mode:
            return "Usage: /unified mode <name> <participant|reactive|off|silent|protokoll>"
        return self._cmd_unified_mode(bridge, data, name, mode)

    async def _run_switch(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified switch <name>"
        return self._cmd_unified_switch(bridge, data, name)

    async def _run_send(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        message = " ".join(args[1:]) if len(args) > 1 else ""
        if not name or not message:
            return "Usage: /unified send <name> <message>"
        return await self._cmd_unified_send(bridge, data, name, message)

    async def _run_identity(self, bridge: str, data: dict, args: list) -> str:
        # /unified identity claim <bridge>~<target>
        # /unified identity confirm <code>
        action = args[0] if args else ""
        if action == "claim":
            target = args[1] if len(args) > 1 else ""
            if not target:
                return "Usage: /unified identity claim <bridge>~<target>"
            return await self._cmd_unified_identity_claim(bridge, data, target)
        if action == "confirm":
            code = args[1] if len(args) > 1 else ""
            if not code:
                return "Usage: /unified identity confirm <code>"
            return self._cmd_unified_identity_confirm(bridge, data, code)
        return "Usage: /unified identity <claim|confirm> ..."

    async def _run_set(self, bridge: str, data: dict, args: list) -> str:
        # /unified set username <name>
        field = args[0] if args else ""
        if field == "username":
            name = " ".join(args[1:]) if len(args) > 1 else ""
            if not name:
                return "Usage: /unified set username <name>"
            return self._cmd_unified_set_username(bridge, data, name)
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
            return self._cmd_unified_protokoll_open(bridge, data, name, sitzung)
        if action == "close":
            if not name:
                return "Usage: /unified protokoll close <name>"
            return self._cmd_unified_protokoll_close(bridge, data, name)
        return "Usage: /unified protokoll <open|close> <name> [sitzung]"

    @staticmethod
    def _unified_help_text() -> str:
        return (
            "Unified Threads — commands (alias /u, e.g. /u c = /unified create):\n"
            "  /u c <name>                  create <name> — new thread\n"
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

    def _cmd_unified_create(self, bridge: str, data: dict, name: str) -> str:
        """Create a unified thread with the sender as first member."""
        if not name:
            return "Usage: /unified create <name>"
        if name in self._unified_threads:
            return f"Unified thread '{name}' already exists."
        member = self._unified_member_record(bridge, data)
        self._unified_threads[name] = {
            "name": name,
            "created_at": _now_iso(),
            "created_by": data.get("sender", ""),
            "members": {self._unified_member_key(bridge, data): member},
            "aliases": [],
            "mode": "participant",
        }
        self._save_unified_threads()
        return f"Created unified thread '{name}'. You are the first member. Reply to unified~{name}."

    def _cmd_unified_status(self, bridge: str, data: dict) -> str:
        """List all unified threads, the merged identities, and usernames (T-065).

        The thread listing is unchanged; the trailing "Identities" section
        groups each canonical person's addresses (from the identity map) and
        shows the display name set via ``/unified set username``.
        """
        if not self._unified_threads and not self._identity_map:
            return "No unified threads yet. Create one with /unified create <name>."
        lines = ["Unified threads:"]
        for name, thread in self._unified_threads.items():
            n = len(thread.get("members", {}))
            lines.append(f"  • {name} — {n} member(s), mode={thread.get('mode', 'participant')}")
        # Identities section (T-065): show merged addresses per person + username.
        if self._identity_map:
            lines.append("")
            lines.append("Identities:")
            for person, entry in self._identity_map.items():
                if isinstance(entry, dict):
                    addrs = list(entry.get("aliases", []))
                    wrappers = entry.get("wrappers", {})
                    for w, alias in wrappers.items():
                        label = f"{w}:{alias}"
                        if label not in addrs:
                            addrs.append(label)
                else:
                    addrs = list(entry)
                display = self._usernames.get(person, person)
                lines.append(f"  • {display} ({person}) — {', '.join(addrs) or '(no aliases)'}")
        return "\n".join(lines)

    def _cmd_unified_members(self, bridge: str, data: dict, name: str) -> str:
        """List the members of a unified thread."""
        thread = self._unified_threads.get(name)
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

        T-062: if the sender's canonical identity (per the identity map)
        is already a member, merge the new ``{bridge}:{chat_id}`` address
        into the existing member's ``addresses`` array instead of creating
        a duplicate entry. The primary member key stays the first address
        the person joined from; ``_find_unified_for_member`` also scans
        ``addresses`` so inbound messages from any merged bridge still
        route to the thread.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        key = self._unified_member_key(bridge, data)
        members = thread["members"]
        if key in members:
            return f"You are already a member of '{name}'."
        # T-062 dedup: same person from a second bridge → merge.
        person = self._resolve_identity(bridge, data.get("sender", ""))
        for m in members.values():
            if m.get("person") == person:
                addr = {
                    "bridge": bridge,
                    "chat_id": data.get("chat", {}).get("id", "") or data.get("sender", ""),
                    "user_id": data.get("sender", ""),
                }
                if addr not in m.setdefault("addresses", []):
                    m["addresses"].append(addr)
                self._save_unified_threads()
                self._paused_threads.get(person, set()).discard(name)
                self._save_paused_threads()
                return f"Joined unified thread '{name}'. Reply to unified~{name}."
        thread["members"][key] = self._unified_member_record(bridge, data)
        self._save_unified_threads()
        self._paused_threads.get(person, set()).discard(name)
        self._save_paused_threads()
        return f"Joined unified thread '{name}'. Reply to unified~{name}."

    def _cmd_unified_leave(self, bridge: str, data: dict, name: str) -> str:
        """Remove the sender from a unified thread."""
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        key = self._unified_member_key(bridge, data)
        if key not in thread.get("members", {}):
            return f"You are not a member of '{name}'."
        del thread["members"][key]
        self._save_unified_threads()
        return f"Left unified thread '{name}'."

    def _cmd_unified_exit(self, bridge: str, data: dict, name: str = "") -> str:
        """Leave the unified session and return to normal chat (T-067/T-068).

        Pauses the sender's routing out of the given thread (or all their
        threads if no name given): their messages from a member chat go back
        to the normal per-bridge chat (own agent session), even though they
        stay a member. Does NOT remove membership (that's `leave`). Re-enter
        with /unified switch <name> or /unified join <name>.
        """
        person = self._resolve_identity(bridge, data.get("sender", ""))
        paused = self._paused_threads.setdefault(person, set())
        if name:
            if name not in self._unified_threads:
                return f"Unified thread '{name}' not found."
            paused.add(name)
        else:
            # Exit all threads this person is a member of.
            for tname, thread in self._unified_threads.items():
                if self._person_in_thread(thread, person):
                    paused.add(tname)
        self._save_paused_threads()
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
        """Set the mode of a unified thread (T-059 implements the logic)."""
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        if mode not in self.UNIFIED_MODES:
            return f"Invalid mode '{mode}'. Valid: {', '.join(self.UNIFIED_MODES)}."
        thread["mode"] = mode
        self._save_unified_threads()
        return f"Mode of '{name}' set to '{mode}'."

    def _cmd_unified_switch(self, bridge: str, data: dict, name: str) -> str:
        """Set the user's active thread (T-064).

        Only allowed on threads the user is already a member of — switch is
        "pick which of my threads is active", not "join a new one". If the
        user isn't a member, reject with a clear message so they join first.
        The active thread is stored per canonical person (identity map),
        so the same person on two bridges switches once.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        person = self._resolve_identity(bridge, data.get("sender", ""))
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
        self._active_threads[person] = name
        # T-068: switching back into a thread unpauses it.
        self._paused_threads.get(person, set()).discard(name)
        self._save_active_threads()
        self._save_paused_threads()
        return f"Switched to unified thread '{name}'. Your messages now go there."

    async def _cmd_unified_send(
        self, bridge: str, data: dict, name: str, message: str
    ) -> str:
        """Send a one-shot message to a unified thread (multicast), without
        switching the active thread (T-064).

        Uses the existing ``send("unified~<name>", ...)`` multicast path —
        every member's routable address gets one outbox file. No membership
        check on the sender: the framework's auth already gates who may
        address the bridge, and ``send`` itself rejects unknown threads.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        if not message:
            return "Usage: /unified send <name> <message>"
        result = await self.send(f"unified~{name}", message)
        if result.success:
            return f"Sent to unified thread '{name}'."
        return f"Send failed: {result.error}"

    # ── Identity claim (T-065) ─────────────────────────────────────────────

    async def _cmd_unified_identity_claim(
        self, bridge: str, data: dict, target: str
    ) -> str:
        """Claim that the sender is also the target identity (T-065).

        Sends a 6-digit code to the target bridge. The claim is only activated
        when the target confirms the code (``/unified identity confirm <code>``),
        proving control of both accounts (challenge-response). The pending
        claim is persisted to ``pending_claims.json`` so it survives a restart.
        """
        if "~" not in target:
            return "Usage: /unified identity claim <bridge>~<target>"
        target_bridge, _, target_id = target.partition("~")
        if target_bridge not in self._bridges:
            return (
                f"Unknown bridge '{target_bridge}'. "
                f"Registered: {', '.join(self._bridges) or '(none)'}"
            )
        source = f"{bridge}:{data.get('sender', '')}"
        code = f"{secrets.randbelow(1_000_000):06d}"
        claim_id = str(uuid.uuid4())[:8]
        self._pending_claims[claim_id] = {
            "code": code,
            "source": source,
            "target": target,
            "expires": time.time() + 300,  # 5 min
            "attempts": 0,
        }
        self._save_pending_claims()
        # Send the code to the target bridge so only someone who reads that
        # bridge can confirm (challenge-response).
        await self._write_outbox(target_bridge, target, text=f"Identity claim code: {code}")
        # T-077: the code is the challenge secret and proves control of the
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
        """Confirm an identity claim with the code (T-065).

        The confirm must come from the claimed target bridge/identity — only
        someone who reads the target bridge received the code, so matching it
        proves control of both accounts (challenge-response). On success the
        target alias is merged into the source person's identity-map entry and
        the pending claim is cleared.

        Two-pass flow (T-086): a wrong code is a FULL miss only when it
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
            for claim_id, claim in list(self._pending_claims.items())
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
            # Merge: add the target alias to the source person.
            source_bridge, _, source_id = claim["source"].partition(":")
            person = self._resolve_identity(source_bridge, source_id)
            entry = self._identity_map.get(person)
            if isinstance(entry, dict):
                entry.setdefault("aliases", [])
                entry.setdefault("wrappers", {})
                if target_id not in entry["aliases"]:
                    entry["aliases"].append(target_id)
                entry["wrappers"][target_bridge] = target_id
            elif isinstance(entry, list):
                # legacy bare list → upgrade to current shape
                if target_id not in entry:
                    entry.append(target_id)
                self._identity_map[person] = {
                    "aliases": entry,
                    "wrappers": {target_bridge: target_id},
                }
            else:
                # no entry yet → create one
                self._identity_map[person] = {
                    "aliases": [source_id, target_id],
                    "wrappers": {source_bridge: source_id, target_bridge: target_id},
                }
            self._save_identity_map()
            del self._pending_claims[claim_id]
            self._save_pending_claims()
            return f"Confirmed. {source_id} and {target_id} are now the same person."
        # Pass 2 (miss): the code matched no candidate — count one attempt on
        # every candidate and drop those that reach the attempt cap. This
        # stays the brute-force guard against code guessing on one's own
        # claim (review finding 2026-08-10); cross- and same-bridge
        # bystanders are only touched on a genuine miss (T-086).
        changed = bool(candidates)
        for claim_id, claim in candidates:
            claim["attempts"] = claim.get("attempts", 0) + 1
            if claim["attempts"] >= self.IDENTITY_CONFIRM_MAX_ATTEMPTS:
                del self._pending_claims[claim_id]
        # Expired candidates were filtered out above; purge them from the
        # persisted map so expired claims do not linger.
        expired = [
            claim_id
            for claim_id, claim in self._pending_claims.items()
            if claim["target"].partition("~")[0] == bridge and time.time() > claim["expires"]
        ]
        for claim_id in expired:
            del self._pending_claims[claim_id]
            changed = True
        if changed:
            self._save_pending_claims()
        return "Invalid or unknown code."

    def _cmd_unified_set_username(self, bridge: str, data: dict, name: str) -> str:
        """Set the display name of the sender's canonical person (T-065).

        Stored per canonical person (identity map) so the same person on two
        bridges sets it once. Persisted to ``usernames.json``.
        """
        if not name:
            return "Usage: /unified set username <name>"
        person = self._resolve_identity(bridge, data.get("sender", ""))
        self._usernames[person] = name
        self._save_usernames()
        return f"Username set to '{name}'."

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

    # ── a2a digest (T-061E) ── adaptive coalesce outside unified threads.
    # Design (2026-11-01, discussion with NovaForge): the first message of
    # a quiet channel dispatches immediately; a true series (a message
    # arriving <= A2A_SERIE_GAP after the previous inbound) opens the
    # digest window; buffered messages flush as ONE bundled turn when the
    # window elapses (idle timer) or the burst cap is reached.
    A2A_BRIDGE_DEFAULT = "a2a"  # override via A2A_DIGEST_BRIDGES env (csv); empty/"off" disables
    A2A_SERIE_GAP = 20.0    # s — series detection
    A2A_DIGEST_WINDOW = 25.0  # s — window once open, then flush
    A2A_BURST_CAP = 8       # messages — flush regardless when reached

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
    # ONE machine for the three buffering regimes (T-061 unified adaptive,
    # T-061E a2a digest, T-059 silent mode) instead of three scattered
    # hand-rolled reducers. Each call site hands the machine a profile
    # dict (see `_buffer_profile_*` below) and its own state dict; the
    # machine owns the state transitions, the window/burst/cooldown
    # decisions and the ONE-turn bundle rendering:
    #
    #   trigger:
    #     "series"    — a message arriving <= ``serie_gap`` after the
    #                   previous inbound opens the digest window (T-061E).
    #     "frequency" — ``threshold_30`` messages within ``window_30`` (or
    #                   ``threshold_60`` within ``window_60``) flip the
    #                   thread to digesting (T-061). The buffer doubles
    #                   as the recent-message ledger for the counts.
    #     "always"    — every message is buffered (T-059 mute switch).
    #   window:   ``digest_until`` — flush once elapsed; sliding profiles
    #             re-arm the window on every buffered message (T-061),
    #             fixed for the a2a digest.
    #   burst:    flush immediately at ``burst_cap`` messages (0 = off,
    #             v2.0.1 keeps unified buffers burst-free).
    #   cooldown: post-flush cooldown defers the NEXT flush only (T-080)
    #             — interactive single messages are never gated (a2a).
    #   header/marker: bundle rendering — "[System: …]" for threads,
    #             "[a2a digest: …]" for peers, the read-only marker for
    #             silent flushes.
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
        family: ``a2a_serie_gap``/… for the a2a digest instance (kept
        verbatim so existing setups keep working) or ``buffer_*`` for
        the unified-thread machine. Lets different bridges run different
        windows without code changes.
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

    def _buffer_profile_series(self, bridge: str) -> dict:
        """a2a digest profile (T-061E).

        PROVISIONAL in the core until T-183 P3: the wrapper will then
        implement the digest itself and these call sites become no-ops
        (see CHANGELOG). Knobs: ``a2a_*`` family so existing
        ``BRIDGE_A2A_*`` envs/bridge configs keep working unchanged.
        """
        return {
            "trigger": "series",
            "ts_key": "last_inbound_ts",
            "serie_gap": self._a2a_param(bridge, "a2a_serie_gap", self.A2A_SERIE_GAP),
            "digest_window": self._a2a_param(
                bridge, "a2a_digest_window", self.A2A_DIGEST_WINDOW),
            "burst_cap": int(self._a2a_param(bridge, "a2a_burst_cap", self.A2A_BURST_CAP)),
            "cooldown": self._a2a_param(bridge, "a2a_cooldown", self.ADAPTIVE_COOLDOWN),
            "sliding": False,
            "window_30": 0.0, "window_60": 0.0,
            "threshold_30": 0, "threshold_60": 0,
            "header": "[a2a digest: {n} messages from {peer}]",
            "marker": "",
        }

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
        caller owns the store (``_save_unified_threads`` /
        ``_save_a2a_digest_states``).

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
        states already carry — ``last_inbound_ts`` for a2a peers,
        ``last_msg_ts`` for unified threads) and writes BOTH keys, so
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
            # flush deadline; the a2a digest uses a fixed window instead.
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

    # ── a2a digest (T-061E): adaptive coalesce without unified threads ─

    def _a2a_digest_bridges(self) -> frozenset:
        """Bridges running the a2a digest (T-061E); A2A_DIGEST_BRIDGES env
        csv overrides, empty/"off" disables."""
        raw = os.getenv("A2A_DIGEST_BRIDGES", self.A2A_BRIDGE_DEFAULT)
        if raw.strip().lower() in ("", "off", "0", "false", "no"):
            return frozenset()
        return frozenset(b.strip() for b in raw.split(",") if b.strip())

    def _a2a_digest_path(self) -> Path:
        return (self._bridge_dir or Path()) / "a2a_digest_states.json"

    def _load_a2a_digest_states(self) -> None:
        self._a2a_digest_states = {}
        p = self._a2a_digest_path()
        try:
            if p.exists():
                data = json.loads(p.read_text("utf-8"))
                if isinstance(data, dict):
                    self._a2a_digest_states = data
        except (OSError, json.JSONDecodeError) as e:
            logger.warning(
                "a2a digest states unreadable: %s (%s) — starting fresh", p, e
            )

    def _save_a2a_digest_states(self) -> None:
        if self._bridge_dir is None:
            return
        self._atomic_write_json(
            self._a2a_digest_path(), self._a2a_digest_states or {}
        )

    def _a2a_digest_state(self, peer: str) -> dict:
        if self._a2a_digest_states is None:
            self._a2a_digest_states = {}
        return self._a2a_digest_states.setdefault(peer, {
            "state": "active",
            "buffer": [],
            "last_inbound_ts": 0.0,
            "digest_until": 0.0,
            "cooldown_until": 0.0,
            # T-182: provenance for the bundle dispatch — the source is
            # built from the REAL bridge (``<bridge>~<peer>``, original
            # chat_type), not a hardcoded a2a prefix.
            "bridge": "",
            "chat_type": "direct",
        })

    def _a2a_param(self, bridge: str, key: str, default: float) -> float:
        """Resolve an a2a digest tuning parameter for one bridge (T-182).

        Family alias of the generic :meth:`_buffer_param` (T-183 P2) —
        the ``a2a_*`` keys are kept verbatim so existing bridge configs
        and ``BRIDGE_A2A_*`` envs resolve exactly as in v2.0.1.
        """
        return self._buffer_param(bridge, key, default)

    def _a2a_note_digest(
        self, peer: str, sender: str, text: str,
        bridge: str = "", chat_type: str = "direct",
    ) -> str:
        """Adaptive a2a coalesce (T-061E).

        Returns ``"pass"`` to dispatch immediately (first message of a
        quiet channel or an isolated message), ``"buffer"`` to swallow
        the message into the open digest window, or the bundle text to
        dispatch as one collected turn (burst cap or window elapsed on
        entry).

        T-182: the caller MUST verify the sender is authorized BEFORE
        calling this — unauthorized traffic is never buffered (it falls
        through to the normal path where the core gate decides). The
        bridge name and original chat_type are recorded in the state so
        the bundle dispatch builds its SessionSource from the real
        bridge.
        """
        # PROVISIONAL (T-183 P2): this method is now a thin a2a shell over
        # the one generic buffer machine (trigger="series", fixed window).
        # T-183 P3 moves the digest into the wrapper entirely and deletes
        # core a2a code paths — see CHANGELOG.
        st = self._a2a_digest_state(peer)
        if bridge:
            # Only the first-sighting bridge stamps provenance (the peer
            # key is adapter-global; a same-peer collision on another
            # bridge keeps its original).
            if not st.get("bridge"):
                st["bridge"] = bridge
            if st.get("chat_type", "direct") == "direct" and chat_type != "direct":
                st["chat_type"] = chat_type
        act, detail = self._buffer_note(
            st, sender, text, self._buffer_profile_series(bridge), peer=peer,
        )
        self._save_a2a_digest_states()
        if act == "dispatch":
            # a2a vocabulary: a quiet-channel message passes through to
            # the normal single-message path (interactive, instant).
            return "pass"
        if act == "flush":
            # T-061F: crash-safe outbox — persist the bundle BEFORE
            # dispatch; _dispatch_a2a_bundle clears it after hand-off.
            # A crash between flush and dispatch loses nothing: the
            # flush timer's recovery pass re-dispatches undelivered
            # entries (at-least-once; a crash after hand-off but before
            # the clear can repeat a bundle — accepted, duplicate turns
            # are harmless context noise).
            self._a2a_pending_append(peer, detail, st)
            return detail
        return "buffer"

    def _a2a_pending_path(self) -> Path:
        return (self._bridge_dir or Path()) / "a2a_pending_bundles.json"

    def _load_a2a_pending(self) -> None:
        p = self._a2a_pending_path()
        data: list = []
        try:
            if p.exists():
                raw = json.loads(p.read_text("utf-8"))
                # canonical: {"bundles": [...]} (dict, fits _atomic_write_json);
                # a bare list is accepted for recovery/hand-edited files
                if isinstance(raw, dict) and isinstance(raw.get("bundles"), list):
                    data = raw["bundles"]
                elif isinstance(raw, list):
                    data = raw
        except (OSError, json.JSONDecodeError) as e:
            logger.warning("a2a pending bundles unreadable: %s (%s)", p, e)
        self._a2a_pending = data

    def _a2a_pending_entries(self) -> list:
        if not isinstance(self._a2a_pending, list):
            self._load_a2a_pending()
        return self._a2a_pending if isinstance(self._a2a_pending, list) else []

    def _save_a2a_pending(self) -> None:
        if self._bridge_dir is None:
            return
        self._atomic_write_json(
            self._a2a_pending_path(), {"bundles": self._a2a_pending_entries()}
        )

    def _a2a_pending_append(self, peer: str, text: str, st: dict) -> None:
        """Record one digest bundle in the crash-safe pending outbox."""
        # T-061F: crash-safe outbox — persist the bundle BEFORE dispatch;
        # _dispatch_a2a_bundle clears it after successful hand-off. A crash
        # between flush and dispatch loses nothing: the flush timer's
        # recovery pass re-dispatches undelivered entries (at-least-once;
        # a crash after hand-off but before the clear can repeat a bundle —
        # accepted, duplicate turns are harmless context noise).
        entries = self._a2a_pending_entries()
        entries.append({
            "id": f"a2ab_{uuid.uuid4().hex[:12]}", "peer": peer,
            # T-182: the recovery dispatch must rebuild the source from the
            # same REAL bridge provenance, not a fallback prefix.
            "bridge": st.get("bridge", ""), "chat_type": st.get("chat_type", "direct"),
            "text": text, "ts": _now_iso(),
        })
        self._a2a_pending = entries
        self._save_a2a_pending()

    # ── protokoll lifecycle (T-059) ──────────────────────────────────

    def _safe_protokoll_name(self, raw: str) -> Optional[str]:
        """Filesystem-safe protokoll sitzung/thread leaf name (T-076).

        Mirrors :meth:`_resolve_media_path`: the candidate artifact path is
        canonicalized and must stay under ``<bridge_dir>/protokoll``; a
        crafted ``../``-traversal (or absolute path) escapes the bridge
        tree and is rejected (returns ``None``). The returned name is the
        ``Path(raw).name`` basename so nested separators collapse to a
        single leaf — the artifact always lands at
        ``<bridge_dir>/protokoll/<thread>/<basename>.md``.
        """
        if not raw or not self._bridge_dir:
            return None
        base = self._bridge_dir / "protokoll"
        candidate = (base / f"{raw}.md")
        try:
            resolved = candidate.resolve()
        except (OSError, ValueError):
            return None
        if not resolved.is_relative_to(self._bridge_dir.resolve()):
            logger.warning(
                "Rejecting protokoll name escaping bridge dir: %r (resolved: %s)",
                raw, resolved,
            )
            return None
        leaf = Path(raw).name
        if not leaf or leaf in (".", ".."):
            return None
        return leaf

    def _protokoll_dir(self, thread_name: str) -> Path:
        """Directory where protokoll artifacts are stored: <bridge_dir>/protokoll/<thread>/.

        T-085: the thread name is used as a filesystem directory component and
        must never escape the ``protokoll`` root. A crafted name like ``../../evil``
        (or an absolute path) is collapsed to its basename leaf, so the artifact
        always lands under ``<bridge_dir>/protokoll/<basename>/``. Lookup by the
        original thread name is unaffected — this only sanitizes the on-disk dir.
        """
        if not self._bridge_dir:
            return Path()
        leaf = Path(thread_name).name
        if not leaf or leaf in (".", ".."):
            return Path()
        return self._bridge_dir / "protokoll" / leaf

    def _cmd_unified_protokoll_open(
        self, bridge: str, data: dict, name: str, sitzung: str = ""
    ) -> str:
        """Open a protokoll session (leader-only).

        ``/unified protokoll open <thread> [sitzung]`` — the sender must be
        the thread leader (``created_by``). Records an active ``protokoll``
        state on the thread that the inbound path appends messages to.
        The session name defaults to the thread name.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        sender = data.get("sender", "")
        if sender != thread.get("created_by", ""):
            return "Protokoll is leader-only. Only the thread creator can open a session."
        # T-076: sanitize the sitzung name BEFORE storing it. A malicious
        # name like `../../evil` would otherwise escape the protokoll dir
        # when the artifact is written on close.
        raw_sitzung = sitzung or name
        sitzung_name = self._safe_protokoll_name(raw_sitzung)
        if sitzung_name is None:
            return (
                f"Invalid protokoll session name '{raw_sitzung}': name must "
                f"not escape the protokoll directory."
            )
        thread["protokoll"] = {
            "name": sitzung_name,
            "opened_at": _now_iso(),
            "opened_by": sender,
            "messages": [],
        }
        thread["mode"] = "protokoll"
        self._save_unified_threads()
        return (
            f"Protokoll session '{sitzung_name}' opened for '{name}'. "
            f"Incoming messages are collected; close with "
            f"/unified protokoll close {name}."
        )

    def _cmd_unified_protokoll_close(
        self, bridge: str, data: dict, name: str
    ) -> str:
        """Close the protokoll session and write the artifact (leader-only).

        Renders the collected messages as Markdown under
        ``<bridge_dir>/protokoll/<thread>/<sitzung>.md`` and clears the
        live ``protokoll`` state. If no session is open, replies with a
        hint instead.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        sender = data.get("sender", "")
        if sender != thread.get("created_by", ""):
            return "Protokoll is leader-only. Only the thread creator can close a session."
        prot = thread.get("protokoll")
        if not prot:
            return (
                f"No open protokoll session for '{name}'. "
                f"Open one with /unified protokoll open {name}."
            )
        # T-076: re-sanitize the stored sitzung name (defence-in-depth —
        # an older adapter version may have accepted a traversal name, or
        # the persistence file may have been tampered with). The artifact
        # path is built from this name; refuse to write if it escapes.
        raw_sitzung = prot.get("name", name)
        sitzung_name = self._safe_protokoll_name(raw_sitzung)
        if sitzung_name is None:
            logger.warning(
                "Rejecting protokoll close with unsafe stored name %r (thread=%s)",
                raw_sitzung, name,
            )
            return (
                f"Invalid protokoll session name '{raw_sitzung}': name "
                f"escapes the protokoll directory. Artifact not written."
            )
        out_dir = self._protokoll_dir(name)
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            return f"Failed to create protokoll dir: {e}"
        lines = [
            f"# Protokoll: {sitzung_name}",
            "",
            f"- Thread: {name}",
            f"- Opened: {prot.get('opened_at', '')}",
            f"- Closed: {_now_iso()}",
            f"- Leader: {prot.get('opened_by', sender)}",
            "",
            "## Verlauf",
            "",
        ]
        msgs = prot.get("messages", [])
        if not msgs:
            lines.append("_Keine Nachrichten gesammelt._")
            lines.append("")
            lines.append(
                "> Hinweis: Diese Sitzung wurde nachträglich angelegt. Die "
                "Zusammenfassung der Historie übernimmt der Agent auf Anforderung."
            )
            lines.append("")
        else:
            for m in msgs:
                ts = m.get("ts", "")
                who = m.get("sender_name") or m.get("sender", "")
                lines.append(f"### {ts} — {who}")
                lines.append("")
                lines.append(m.get("text", ""))
                lines.append("")
        artifact = out_dir / f"{sitzung_name}.md"
        try:
            artifact.write_text("\n".join(lines), "utf-8")
        except OSError as e:
            return f"Failed to write protokoll artifact: {e}"
        # Clear the live state and revert to participant mode.
        thread["protokoll"] = None
        thread["mode"] = "participant"
        self._save_unified_threads()
        return (
            f"Protokoll session '{sitzung_name}' closed. "
            f"Artifact: {artifact}"
        )

    # ── Polling ─────────────────────────────────────────────────────

    def _unlink_inbox_file(self, filepath: Path) -> None:
        """Remove a processed inbox file and its seen-marker (T-089).

        Wraps the plain unlink in OSError-quiet (like every caller did) and
        additionally discards the path from ``_seen_files``: previously the
        set only ever grew, so entries for already-deleted files accumulated
        for the whole process lifetime. With the discard the set stays
        proportional to the number of in-flight files.
        """
        try:
            filepath.unlink()
        except OSError:
            pass
        self._seen_files.discard(str(filepath.absolute()))

    async def _poll_loop(self) -> None:
        """Poll all bridge inbox directories continuously."""
        while self._running:
            try:
                await self._poll_all()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Poll error: %s", e)
            await asyncio.sleep(self._poll_interval)

    async def _poll_all(self) -> None:
        """Check each bridge's inbox for new files."""
        for bridge in self._bridges:
            inbox_dir = self._bridge_dir / "inbox" / bridge
            if not inbox_dir.exists():
                continue
            try:
                files = sorted(inbox_dir.iterdir(), key=lambda p: p.stat().st_mtime)
            except OSError:
                continue

            for filepath in files:
                if not filepath.suffix == ".json":
                    continue
                # T-072: reject symlinks in the inbox. The inbox is a
                # drop-point that the wrapper writes real files to; a
                # symlink could point at /etc/passwd or another bridge's
                # state file, letting a malicious or compromised wrapper
                # read arbitrary files through the adapter. Reject (skip
                # + mark seen) without following the link.
                if filepath.is_symlink():
                    logger.warning(
                        "Rejecting symlink in inbox (T-072): %s", filepath
                    )
                    self._seen_files.add(str(filepath.absolute()))
                    continue
                key = str(filepath.absolute())
                if key in self._seen_files:
                    continue

                try:
                    data = json.loads(filepath.read_text("utf-8"))
                except (json.JSONDecodeError, OSError) as e:
                    # T-097: do NOT mark seen — the file may be a torn read
                    # of a concurrent atomic write (T-094/T-096) or recover
                    # later. Retried on the next poll — up to
                    # PARSE_FAILURE_LIMIT attempts (T-098), after which the
                    # file is quarantined as *.corrupt (renamed, not
                    # deleted — content stays available for forensics) so
                    # the *.json glob no longer picks it up. A permanently
                    # corrupt file otherwise spams a warning every poll
                    # (1s) forever.
                    n = self._parse_failures.get(key, 0) + 1
                    if n >= self.PARSE_FAILURE_LIMIT:
                        corrupt = filepath.with_suffix(
                            filepath.suffix + ".corrupt"
                        )
                        try:
                            filepath.rename(corrupt)
                        except OSError:
                            pass  # retried next poll
                        self._parse_failures.pop(key, None)
                        self._seen_files.add(key)
                        logger.error(
                            "Quarantined inbox file after %d failed parses"
                            " (T-098): %s -> %s (%s)",
                            n, filepath, corrupt, e,
                        )
                    else:
                        self._parse_failures[key] = n
                        logger.warning("Invalid JSON in %s (will retry): %s",
                                       filepath, e)
                    continue
                # Parse succeeded: reset the failure counter (a torn read
                # that later succeeds must not accumulate toward quarantine).
                self._parse_failures.pop(key, None)
                self._seen_files.add(key)

                await self._process_incoming(bridge, data, filepath)

    def _apply_inbound_rules(
        self, bridge: str, data: dict, text: str
    ) -> tuple[Optional[str], str]:
        """Apply the manifest's ``inbound_rules`` (T-183). Drop-only.

        Returns ``(drop_reason, effective_text)``: a reason string when the
        message must be dropped (caller unlinks the inbox file and writes
        the receipt), or ``None`` when it flows on. ``effective_text`` is
        the possibly marker-stripped text to use downstream.

        Rules (all fail-closed — a wrong rule deletes messages, it never
        grants anything):
        - ``echo_marker``: text starting with the marker is an echo copy of
          a previously piped message. Empty payload → drop
          (``echo_marker_empty``); real payload → marker stripped, flows on.
        - ``drop_empty_from``: a pure-ack turn (empty text, no attachments)
          from the declared service → drop (``echo_ack_dropped``). Media-only
          messages (empty text + attachments) pass untouched.
        - ``drop_own_sender``: a message whose raw sender id is in the
          declared own-identity list → drop (``echo_own_sender``).

        No authorization rule exists here by design (T-183 trust boundary:
        a wrapper may only narrow its own stream; the gateway gates decide
        what is authorized).
        """
        manifest = self._manifests.get(bridge)
        rules = getattr(manifest, "inbound_rules", None) if manifest else None
        if not rules:
            return None, text
        marker = rules.get("echo_marker")
        if marker and text.strip().startswith(marker):
            payload = text.strip()[len(marker):].strip()
            if not payload:
                return "echo_marker_empty", text
            return None, payload
        empty_from = rules.get("drop_empty_from")
        if (
            empty_from
            and getattr(manifest, "service", None) == empty_from
            and not text.strip()
            and not data.get("attachments")
        ):
            return "echo_ack_dropped", text
        own_senders = rules.get("drop_own_sender")
        if own_senders:
            sender = str(data.get("sender", "")).strip()
            if sender and sender in own_senders:
                return "echo_own_sender", text
        return None, text

    async def _process_incoming(
        self, bridge: str, data: dict, filepath: Path
    ) -> Optional[dict]:
        """Parse an inbox JSON file and dispatch as MessageEvent or reaction.

        Returns the deliver receipt (T-274 P5) for message paths —
        ``{"delivered_to_agent": bool, "drop_reason": str | None}`` — or
        ``None`` for reactions and ``/unified`` commands (their own ack
        semantics, no receipt).
        """
        # Check for reaction events
        if data.get("type") == "reaction":
            await self._process_reaction(bridge, data, filepath)
            return None

        # Validate required fields
        sender = data.get("sender", "")
        text = data.get("text", "")
        chat = data.get("chat", {})
        chat_id = chat.get("id", "") or sender
        chat_type = chat.get("type", "direct")
        chat_name = chat.get("name")

        if not sender:
            logger.warning("Inbox message missing 'sender', skipping %s", filepath)
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="missing_sender",
            )

        # T-274 P2: drop a mirrored copy whose dedupe_key is already in the
        # persisted ledger BEFORE any turn, relay or command parsing (the
        # loop-breaking gate; transport ids are fresh per hop and cannot
        # catch re-id-ing wrapper chains). A first-sighting key is recorded
        # immediately — crash-safe: a keyed message is effectively
        # once-only, which is exactly right for traffic that was already
        # mirrored once.
        inbound_dedupe_key = self._inbound_dedupe_key(data)
        if self._is_seen_dedupe_key(inbound_dedupe_key):
            logger.info(
                "Mirror copy suppressed (T-274): dedupe_key=%s bridge=%s",
                inbound_dedupe_key, bridge,
            )
            self._unlink_inbox_file(filepath)
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="dedupe_key_seen", dedupe_key=inbound_dedupe_key,
            )
        if inbound_dedupe_key:
            self._record_dedupe_key(inbound_dedupe_key)

        # T-100: drop wrapper-id duplicates before any dispatch (a crash
        # between dispatch and unlink, or a wrapper retry, must not send
        # the same message to the agent twice). Id-less messages stay
        # at-least-once as documented.
        if self._is_duplicate(bridge, data):
            logger.info(
                "Duplicate inbound message suppressed (T-100): %s %s",
                bridge, data.get("id") or data.get("message_id"),
            )
            self._unlink_inbox_file(filepath)
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="duplicate_id",
            )

        # ── inbound_rules echo hook (T-183): manifest-declared, drop-only ──
        # The echo copy mechanism (T-061G, observed on NovaForge 2026-11-01)
        # is generic now: the wrapper declares its own echo policy in the
        # manifest. The rules can only NARROW what reaches the core (drop
        # echo copies / ack turns / the wrapper's own echoes). There is no
        # authorization rule and there never will be one here: grant rights
        # stay operator-owned at the core gates. A manifest without rules
        # behaves exactly like before. Sits BEFORE the /unified handling so
        # dropped echoes never enter thread bookkeeping.
        drop_reason, text = self._apply_inbound_rules(bridge, data, text)
        if drop_reason:
            self._unlink_inbox_file(filepath)
            logger.info(
                "Dropped by inbound_rules (reason=%s, bridge '%s'): %s",
                drop_reason, bridge, filepath,
            )
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason=drop_reason,
            )

        # /unified commands (T-058): treat as adapter command, not a normal
        # message. Parsed and dispatched here so they never reach the agent.
        # Alias: /u <sub> is shorthand for /unified <sub> (T-067).
        stripped = text.strip()
        if stripped.startswith("/unified") or stripped.startswith("/u "):
            if stripped.startswith("/u "):
                # normalize /u c Team1 → /unified create Team1
                # (subcommand aliases: c→create, j→join, l→leave, x→exit,
                #  m→mode, s→switch, st→status, me→members, d→send)
                alias_text = stripped[3:].strip()
                parts2 = alias_text.split()
                sub = parts2[0] if parts2 else "help"
                sub_aliases = {
                    "c": "create", "j": "join", "l": "leave", "x": "exit",
                    "m": "mode", "s": "switch", "st": "status",
                    "me": "members", "d": "send", "h": "help", "?": "help",
                }
                mapped = sub_aliases.get(sub, sub)
                rest = " ".join(parts2[1:]) if len(parts2) > 1 else ""
                text = f"/unified {mapped} {rest}".strip()
                data = dict(data)
                data["text"] = text
            # T-074: /unified commands have OUTBOUND side effects
            # (identity claim sends a code to an arbitrary target; protokoll
            # writes artifacts). Unlike plain messages (the DM pairing flow
            # must reach the gateway before any authz decision — see the
            # comment below), these commands must NEVER run for an
            # unauthorized sender: they would let an unapproved user push
            # outbound traffic to any target. Gate here, before dispatch.
            # T-182: the gate compares the QUALIFIED sender id (same-exact
            # semantics as the core gateway gate) so ``<bridge>~<sender>``
            # entries only authorize their own bridge.
            sender_id = data.get("sender", "")
            if not self._is_user_allowed(bridge, _qualified_user_id(bridge, sender_id)):
                logger.warning(
                    "Rejecting /unified command from unauthorized sender %s "
                    "(bridge=%s)", sender_id, bridge,
                )
                self._unlink_inbox_file(filepath)
                return None
            await self._handle_unified_command(bridge, data, filepath)
            return None

        # a2a digest (T-061E): adaptive coalesce for A2A peer traffic,
        # deliberately outside unified threads (`mode=a2a` — same digest
        # machinery pattern, own state file, own flush loop). Attachments
        # bypass the digest; /unified commands never reach it (handled
        # above).
        if not data.get("attachments") and bridge in self._a2a_digest_bridges():
            peer = chat_id or sender
            # T-182 (teknium review on PR #165859): authorize BEFORE
            # buffering. Unauthorized senders are never buffered — the
            # message falls through to the normal path, where the core
            # gateway gate decides (pairing/decline/ignore). This keeps
            # unauthorized content out of the persisted digest state while
            # the general flow stays: inbox → auth → buffer → session.
            sender_qualified = _qualified_user_id(bridge, sender)
            authorized = self._is_user_allowed(bridge, sender_qualified)
            if not authorized:
                logger.info(
                    "a2a digest: unauthorized sender %s on %s — skipping "
                    "buffer (falls through to the gateway gate)", sender, bridge,
                )
            else:
                act = self._a2a_note_digest(
                    peer, sender, text, bridge=bridge, chat_type=chat_type,
                )
                if act == "buffer":
                    self._unlink_inbox_file(filepath)
                    return self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="a2a_digest_buffered",
                    )
                if act and act != "pass":
                    # Bundle: dispatch via the a2a outbox (T-061F — crash-safe,
                    # pending cleared after hand-off). Authorization runs inside
                    # handle_message (gateway framework), same as the direct
                    # path. The buffered messages AND the current message are
                    # already joined in the bundle text.
                    await self._dispatch_a2a_bundle(
                        peer, act, bridge=bridge, chat_type=chat_type,
                    )
                    self._unlink_inbox_file(filepath)
                    return self._write_delivery_receipt(
                        bridge, data, filepath, delivered=True, reason=None,
                    )
                # act == "pass": fall through to the normal single-message path
                # (interactive turn, deliberately instant — the post-flush
                # cooldown gates flushes, never interactive single messages).

        # User authorization is handled by the Gateway framework
        # (authz_mixin._is_user_authorized), which reads BRIDGE_ALLOWED_USERS
        # via the plugin registry and default-denies. The adapter must NOT
        # gate here: deleting the file before the gateway sees it would break
        # the DM pairing flow (a new user's first DM would be dropped before
        # the gateway can issue a pairing code). Let the framework decide.

        # ── Stable gateway message_id (T-073) ───────────────────────────
        # The framework does not auto-assign a message_id for plugin-emitted
        # events (only in the text-debounce path), so ``event.message_id``
        # would stay ``None`` and the reply map would be keyed by a throwaway
        # uuid4 that no later ``reply_to`` can ever match. We mint a stable,
        # per-inbound-message id and set it on the event below (so
        # ``_reply_anchor_for_event(event)`` returns it) and register the
        # reply map under that same value.
        # Minted BEFORE the unified mapping so the T-063 relay can stamp a
        # dedupe_key derived from it into every mirror copy (T-274 P2).
        gateway_msg_id = str(uuid.uuid4())
        # Receipt identity: set by the unified branch when a mirror key is
        # minted/propagated; plain non-thread messages carry no key.
        receipt_key = ""

        # Build session source. The session chat_id MUST be the routable
        # address (<bridge>~<target>, T-056) so the gateway can route a
        # session reply back to the bridge. The raw identity stays as the
        # chat_name for display.
        thread_id = data.get("thread_id") or data.get("thread_root")

        # Unified thread mapping (T-058): if {bridge}:{chat_id} is a member of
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
        unified_name = self._find_unified_for_member(bridge, chat_id)
        # T-068: if the user exited (paused) this thread, do NOT route the
        # message into the unified thread — they stay a member but write a
        # normal DM with the agent (own session, not the shared one). The
        # membership lookup above would still match, so we skip it here.
        if unified_name:
            person_for_pause = self._resolve_identity(bridge, sender)
            if person_for_pause in self._paused_threads and \
               unified_name in self._paused_threads[person_for_pause]:
                unified_name = None
        if not unified_name:
            # T-064: if the user has an active thread, map onto it. This
            # covers the case where the user is a member via a different
            # bridge/address (or joined then switched) — the membership
            # lookup above misses, but the user's explicit "switch" tells
            # us where they want their messages to go.
            person = self._resolve_identity(bridge, sender)
            active = self._active_threads.get(person)
            if active and active in self._unified_threads:
                unified_name = active
        if unified_name:
            thread = self._unified_threads[unified_name]
            n_members = len(thread.get("members", {}))
            unified_chat_id = f"unified~{unified_name}"
            # The user's unified handle (T-066) is used for BOTH the session
            # user_name (the [Kesuek] prefix the gateway shows) AND the
            # routing context. The thread is decoupled from raw bridge
            # identities — the sender's display name is the unified handle,
            # not the talk/imsg sender_name.
            from_handle = self._resolve_unified_handle(bridge, sender)
            display_handle = from_handle[len("unified~"):] if from_handle.startswith("unified~") else from_handle
            source = SessionSource(
                platform=Platform("bridge-adapter"),
                chat_id=unified_chat_id,
                chat_name=unified_name,
                chat_type="thread",
                user_id=_qualified_user_id(bridge, sender),
                user_name=display_handle,
                thread_id=unified_name,
            )
            # Routing context for the AGENT (what it sees on an inbound
            # message). Names the unified handle AND the source bridge so the
            # agent knows where the message came from: "Message from Kesuek
            # over talk~, unified thread 'Team1', reply to unified~Team1".
            routing_ctx = (
                f"Message from {display_handle} over {bridge}~, "
                f"unified thread '{unified_name}', "
                f"reply to unified~{unified_name}"
            )
            # Message relay (T-063): mirror the message to the other member
            # bridges so all participants see the full conversation. Runs in
            # ALL modes — the mode controls how the AGENT reacts, not whether
            # the humans see the message. Placed BEFORE the adaptive buffer
            # check so the humans see the message immediately even while the
            # agent is digesting. The agent still gets the original below.
            # Use the user's unified handle (T-066) so the relay shows "Kesuek"
            # not the raw bridge identity. Strip the "unified~" prefix for
            # display — in a unified thread everything is unified, so
            # "[Kesuek]" reads cleaner than "[unified~Kesuek]".
            relay_name = self._resolve_unified_handle(bridge, sender)
            if relay_name.startswith("unified~"):
                relay_name = relay_name[len("unified~"):]
            # T-274 P2: the logical message identity for this dispatch. A
            # first-sighting copy that already carries a dedupe_key (a hop
            # of a mirrored message) propagates ITS key so every further
            # hop stays the same logical message; a fresh inbound mints one
            # from its gateway_msg_id. Every mirror copy carries it — and
            # the ledger saw/notes it, so a later loop-back hop is dropped.
            mirror_key = inbound_dedupe_key or self._mint_dedupe_key(gateway_msg_id)
            receipt_key = mirror_key
            await self._relay_to_other_members(
                unified_name, bridge, relay_name, text, dedupe_key=mirror_key,
            )
        else:
            routable_chat_id = f"{bridge}~{chat_id}"
            source = SessionSource(
                platform=Platform("bridge-adapter"),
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
            # digging into raw_message. (Bridge-target separator is ``~`` — T-056.)
            routing_ctx = f"Message from {sender}, bridge {bridge}, reply to {routable_chat_id}"
            if data.get("reply_to"):
                routing_ctx += f" (reply_to {data.get('reply_to')})"

        # Unified thread modes (T-059): the thread's ``mode`` field controls
        # the dispatch behavior of all member messages. ``participant`` (the
        # default) falls through to the normal dispatch path below — the
        # agent decides whether to reply. The other three modes are
        # deterministic, enforced here BEFORE the gateway sees the message.
        if unified_name:
            mode = self._unified_threads[unified_name].get("mode", "participant")
            if mode == "reactive" and not self._is_mentioned(text, bridge):
                # Mention-gating like a group chat: drop the message and the
                # inbox file so it isn't re-seen.
                self._unlink_inbox_file(filepath)
                return self._write_delivery_receipt(
                    bridge, data, filepath, delivered=False,
                    reason="mode_reactive_no_mention",
                )
            if mode == "off":
                # Off: the agent gets nothing — no context, no turn. Drop
                # the message and the inbox file. (Distinct from `silent`,
                # which is the mute switch: the agent reads along via digest
                # but never replies.)
                self._unlink_inbox_file(filepath)
                return self._write_delivery_receipt(
                    bridge, data, filepath, delivered=False,
                    reason="mode_off",
                )
            if mode == "silent":
                # Silent (mute switch): the agent reads along but never
                # replies. EVERY message is collected into a per-thread
                # buffer and flushed periodically (digest_interval) as one
                # bundled turn, so the agent keeps context without
                # responding. Unlike the adaptive digest (which only bundles
                # under high frequency), silent always buffers — it's a mute
                # switch, not a load-shedder. (Distinct from `off`, which
                # drops messages entirely.)
                # T-183 P2: silent mode runs on the ONE generic buffer
                # machine (trigger="always", marker marks each flushed
                # bundle read-only). Unauthorized traffic is never
                # buffered (machine-wide rule, v2.0.1): it falls through
                # to the normal path where the core gate decides.
                sender_qualified = _qualified_user_id(bridge, sender)
                if not self._is_user_allowed(bridge, sender_qualified):
                    logger.info(
                        "silent digest: unauthorized sender %s on %s — skipping "
                        "buffer (falls through to the gateway gate)", sender, bridge,
                    )
                else:
                    st = self._adaptive_state(unified_name)
                    act, detail = self._buffer_note(
                        st, sender, text, self._buffer_profile_always(bridge),
                        peer=unified_name,
                    )
                    self._save_unified_threads()
                    if act == "buffer":
                        self._unlink_inbox_file(filepath)
                        # Silence-guard (T-274 P5): buffered, no turn yet.
                        return self._write_delivery_receipt(
                            bridge, data, filepath, delivered=False,
                            reason="silent_buffered",
                        )
                    # Flush-on-entry: the bundle (including THIS message
                    # and the read-only marker) rides the current
                    # message's dispatch = ONE turn.
                    text = detail
                # Fall through to dispatch (the agent reads the digest but
                # is instructed not to reply).
            if mode == "protokoll":
                # Protocol mode: collect the message into the live session
                # (if one is open) instead of dispatching it. If no session
                # is open, fall through to normal dispatch so a stray
                # mode=protokoll without /unified protokoll open doesn't
                # silently swallow messages.
                prot = self._unified_threads[unified_name].get("protokoll")
                if prot is not None:
                    prot["messages"].append({
                        "ts": _now_iso(),
                        "sender": sender,
                        "sender_name": data.get("sender_name") or sender,
                        "text": text,
                    })
                    self._save_unified_threads()
                    # Not dispatched — protocol logs, doesn't reply.
                    self._unlink_inbox_file(filepath)
                    return self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="protokoll_collected",
                    )

        # Adaptive digest (T-061): if the thread is in ``digesting`` state,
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
        # T-183 P2: this runs on the ONE generic buffer machine
        # (trigger="frequency"). Unauthorized traffic is never buffered
        # (machine-wide rule, v2.0.1): it falls through to the normal
        # path where the gateway gate decides.
        if unified_name:
            mode = self._unified_threads[unified_name].get("mode", "participant")
            if mode == "participant":
                sender_qualified = _qualified_user_id(bridge, sender)
                if not self._is_user_allowed(bridge, sender_qualified):
                    logger.info(
                        "adaptive digest: unauthorized sender %s on %s — skipping "
                        "buffer (falls through to the gateway gate)", sender, bridge,
                    )
                else:
                    st = self._adaptive_state(unified_name)
                    act, detail = self._buffer_note(
                        st, sender, text, self._buffer_profile_frequency(bridge),
                        peer=unified_name,
                    )
                    self._save_unified_threads()
                    if act == "flush":
                        # Flush-on-entry: the bundle (including THIS
                        # message) rides the current dispatch = ONE turn.
                        # Swap the message text for the bundle and let the
                        # normal dispatch path build the event + routing ctx.
                        text = detail
                    elif act == "buffer":
                        # "flip": the message opened the window (threshold
                        # met); "wait"/"cool": the window was already open
                        # (deferred — T-080 cooldown or unelapsed window).
                        reason = (
                            "adaptive_frequency_buffered"
                            if detail == "flip"
                            else "adaptive_digest_buffered"
                        )
                        self._unlink_inbox_file(filepath)
                        return self._write_delivery_receipt(
                            bridge, data, filepath, delivered=False,
                            reason=reason,
                        )
                    # act == "dispatch": fall through to the normal path.

        effective_text = f"{text}\n\n[{routing_ctx}]" if text else f"[{routing_ctx}]"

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
                abs_path = self._resolve_media_path(raw_path)
                if abs_path and abs_path.exists():
                    media_urls.append(str(abs_path))
                    media_types.append(att.get("type", "document"))
                else:
                    logger.warning(
                        "Attachment not found: %s (resolved: %s)", raw_path, abs_path
                    )

        # ── Stable gateway message_id (T-073) ───────────────────────────
        # ``gateway_msg_id`` was minted above (before the unified mapping)
        # so the relay below could stamp ``metadata.dedupe_key`` — a hash of
        # it — into every mirror copy (T-274 P2). The event carries the SAME
        # id, so ``_reply_anchor_for_event(event)`` returns it and the reply
        # map is registered under that same value.

        # T-061G retained: agent-to-agent transports (service match, not the
        # echo rules — shaping and transport semantics are separate concerns)
        # keep reply_expected=False so intentional silence stays legitimate.
        manifest_t = self._manifests.get(bridge)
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
            # T-061G: agent-to-agent transports — intentional silence
            # (NO_REPLY) is legitimate; the peer's loop guard handles absent
            # replies. Without this the gateway rejects the silence marker
            # and sends an auto notice, which the a2a-service echoes back
            # (loop fuel).
            reply_expected=False if agent_transport else None,
        )

        # Register the gateway_msg_id → {bridge, local_msg_id} mapping so
        # cross-bridge reply chains resolve (T-060). The key is the SAME
        # gateway_msg_id set on the event above, so a downstream
        # ``reply_to=event.message_id`` resolves to the bridge-local id.
        local_id = data.get("id") or data.get("message_id") or ""
        if local_id:
            # T-078: stamp the entry with ``ts`` so _save_reply_map can
            # prune entries older than REPLY_MAP_TTL (the map would otherwise
            # grow unbounded — each inbound appends, each save rewrites all).
            self._reply_map[gateway_msg_id] = {
                "bridge": bridge, "local_msg_id": local_id, "ts": time.time(),
            }
            self._save_reply_map()

        # Mention gating for group chats
        if chat_type != "direct" and not self._is_mentioned(text, bridge):
            logger.debug("Not mentioned in group chat, skipping: %s", filepath)
            # Remove the file so it isn't re-seen forever. _seen_files already
            # marks it, so without the unlink a dropped group message stays in
            # the inbox AND in _seen_files → never processed again until the
            # gateway restarts (the "needs a restart" bug). Mirror the
            # is_user_allowed path which also unlinks.
            self._unlink_inbox_file(filepath)
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="group_no_mention",
            )

        # T-100: record the wrapper-local id BEFORE dispatch. If a crash
        # happens between here and the unlink, the id is already recorded,
        # so the retry poll (or a post-restart re-poll) drops the file as
        # a duplicate instead of re-dispatching it.
        self._record_dispatched_id(
            bridge, data.get("id") or data.get("message_id") or ""
        )

        await self.handle_message(event)

        # Remove processed file
        self._unlink_inbox_file(filepath)

        # T-274 P5: the event passed every adapter-level gate and was handed
        # to the gateway framework for an agent turn.
        return self._write_delivery_receipt(
            bridge, data, filepath, delivered=True, reason=None,
            dedupe_key=receipt_key,
        )

    async def _process_reaction(
        self, bridge: str, data: dict, filepath: Path
    ) -> None:
        """Handle a reaction event from the inbox."""
        if not self._reaction_handler:
            logger.debug("No reaction handler set, skipping reaction")
            self._unlink_inbox_file(filepath)
            return

        reaction_event = {
            "platform": "bridge-adapter",
            "event_name": data.get("event", "reaction:added"),
            "reaction": data.get("reaction", ""),
            "user_id": data.get("sender", ""),
            "item_user_id": data.get("item_user_id", ""),
            "channel_id": data.get("chat", {}).get("id", ""),
            "message_ts": data.get("message_id", ""),
            "event_ts": data.get("timestamp", ""),
            "raw_event": data,
        }
        try:
            await self._reaction_handler(reaction_event)
        except Exception as e:
            logger.warning("Reaction handler failed: %s", e)

        self._unlink_inbox_file(filepath)

    # ── Sending ──────────────────────────────────────────────────────

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        """Write an outgoing text message to the outbox.

        Routing fallback (T-053): if the target isn't routable — the bridge
        prefix isn't registered, or the target doesn't match the bridge's
        ``target_format`` — no outbox file is written. Instead a
        ``SendResult(success=False, error=...)`` is returned with a clear
        message so the caller (agent) can correct the addressing instead of
        silently dropping or misrouting the message.

        Unified threads (T-058): a target of the form ``unified~<name>`` is
        special-cased *before* bridge resolution — the message is multicast
        to every member's own routable address (one outbox JSON per member
        bridge), so a single agent reply reaches all bridges sharing the
        thread.
        """
        if isinstance(content, list):
            text = " ".join(str(c) for c in content if c)
        else:
            text = str(content)

        # Unified multicast (T-058): must run before _resolve_bridge_or_none,
        # since "unified" is not a registered bridge prefix and would
        # otherwise trigger the T-053 routing fallback.
        if chat_id.startswith("unified~"):
            name = chat_id.split("~", 1)[1]
            thread = self._unified_threads.get(name)
            if not thread:
                return SendResult(
                    success=False,
                    message_id="",
                    error=f"Unified thread '{name}' not found",
                    error_kind="routing",
                )
            members = thread.get("members", {})
            if not members:
                return SendResult(
                    success=False,
                    message_id="",
                    error=f"Unified thread '{name}' has no members",
                    error_kind="routing",
                )
            results = []
            resolved_reply_to = self._resolve_reply_to(reply_to)
            # Agent replies into a unified thread are prefixed with the
            # agent's handle (T-066) so recipients see "[Felix] ..." not an
            # anonymous message.
            agent_text = f"[{self._agent_handle}] {text}" if text else text
            for member in members.values():
                # T-062: a member may have multiple bridge addresses (the
                # same person joined from several bridges). Multicast to
                # the primary address AND every merged address, deduping
                # so a duplicate address (shouldn't happen, but defensive)
                # isn't sent twice.
                addrs = [(member.get("bridge"), member.get("chat_id"))]
                for a in member.get("addresses", []):
                    addrs.append((a.get("bridge"), a.get("chat_id")))
                seen: set[tuple] = set()
                for mb, mc in addrs:
                    if not mb or not mc:
                        continue
                    if (mb, mc) in seen:
                        continue
                    seen.add((mb, mc))
                    r = await self._write_outbox(
                        mb, f"{mb}~{mc}", text=agent_text, reply_to=resolved_reply_to,
                    )
                    results.append(r)
            ok = bool(results) and all(r.success for r in results)
            return SendResult(
                success=ok,
                message_id=",".join(r.message_id for r in results if r.message_id),
                error="" if ok else "one or more member sends failed",
            )

        bridge = self._resolve_bridge_or_none(chat_id)
        if bridge is None:
            return SendResult(
                success=False,
                message_id="",
                error=(
                    f"Target '{chat_id}' is not routable: bridge prefix "
                    f"unknown. Registered bridges: "
                    f"{', '.join(self._bridges) or '(none)'}. "
                    f"Address as <bridge>~<target>, e.g. imsg~user@example.com."
                ),
                error_kind="routing",
            )

        # Extract the target portion (after "<bridge>~") for format validation.
        # The ~ separator (T-056) keeps the bridge prefix out of the target
        # so it can't mask an invalid target (e.g. a digit in the prefix
        # satisfying the ``phone`` digit check).
        target_part = chat_id.split("~", 1)[1] if "~" in chat_id else chat_id
        if not self._validate_target(bridge, target_part):
            manifest = self._manifests.get(bridge)
            formats = ", ".join(manifest.target_format) if manifest else "any"
            return SendResult(
                success=False,
                message_id="",
                error=(
                    f"Target '{chat_id}' is not routable: '{target_part}' does "
                    f"not match bridge '{bridge}' target_format ({formats}). "
                    f"Use a valid target for this bridge."
                ),
                error_kind="routing",
            )

        thread_id = (metadata or {}).get("thread_id")
        resolved_reply_to = self._resolve_reply_to(reply_to)
        return await self._write_outbox(bridge, chat_id, text=text, reply_to=resolved_reply_to, thread_id=thread_id)

    async def send_typing(self, chat_id):
        """Write a typing indicator to the outbox."""
        bridge = self._resolve_bridge(chat_id)
        return await self._write_outbox(bridge, chat_id, typing=True)

    async def send_image(self, chat_id, image_url, caption=None, reply_to=None):
        """Write an image message to the outbox."""
        bridge = self._resolve_bridge(chat_id)
        out_id = str(uuid.uuid4())[:8]
        rel_path = self._copy_to_media_dir(bridge, image_url, out_id, "outgoing")
        if not rel_path:
            rel_path = image_url
        attachment = {
            "type": "image",
            "path": rel_path,
            "caption": caption or "",
        }
        resolved_reply_to = self._resolve_reply_to(reply_to)
        return await self._write_outbox(
            bridge, chat_id, text=caption or "", attachments=[attachment],
            reply_to=resolved_reply_to,
        )

    async def send_document(self, chat_id, path, caption=None, reply_to=None):
        """Write a document message to the outbox."""
        bridge = self._resolve_bridge(chat_id)
        out_id = str(uuid.uuid4())[:8]
        rel_path = self._copy_to_media_dir(bridge, path, out_id, "outgoing")
        if not rel_path:
            rel_path = path
        attachment = {
            "type": "document",
            "path": rel_path,
            "caption": caption or "",
        }
        resolved_reply_to = self._resolve_reply_to(reply_to)
        return await self._write_outbox(
            bridge, chat_id, text=caption or "", attachments=[attachment],
            reply_to=resolved_reply_to,
        )

    async def get_chat_info(self, chat_id):
        return {"name": chat_id, "type": "dm"}

    # ── Reaction handler registration ────────────────────────────────

    def set_reaction_handler(
        self, handler: Optional[callable]
    ) -> None:
        """Register a handler for reaction events from the inbox."""
        self._reaction_handler = handler

    # ── Status polling ──────────────────────────────────────────────

    async def _status_loop(self) -> None:
        """Periodically read status/ files and log bridge health."""
        while self._running:
            try:
                await self._poll_status()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug("Status poll error: %s", e)
            await asyncio.sleep(STATUS_POLL_INTERVAL)

    async def _poll_status(self) -> None:
        """Read status/<bridge>/ files and log health info."""
        for bridge in self._bridges:
            status_dir = self._bridge_dir / "status" / bridge
            if not status_dir.exists():
                continue
            try:
                for f in sorted(status_dir.glob("*.json")):
                    try:
                        data = json.loads(f.read_text("utf-8"))
                        connected = data.get("connected", False)
                        error = data.get("error")
                        if error:
                            logger.warning(
                                "Bridge '%s' reports error: %s", bridge, error
                            )
                        elif not connected:
                            logger.info("Bridge '%s' is disconnected", bridge)
                        else:
                            logger.debug(
                                "Bridge '%s' healthy (last_seen: %s)",
                                bridge, data.get("last_seen", "?"),
                            )
                    except (json.JSONDecodeError, OSError):
                        continue
            except OSError:
                continue

    # ── Adaptive buffer flush timer (T-183 P2) ────────────────────────

    async def _buffer_flush_loop(self) -> None:
        """Idle flush for ALL adaptive buffers (T-183 P2).

        One merged task (formerly the silent flush loop, T-059, and the
        a2a flush loop, T-061E/F) ticking every 5 s: recovers undelivered
        a2a bundles and flushes every open window whose digest_until has
        elapsed — a2a digest states and silent-mode threads. Cooldown
        defers each flush (T-080 semantics). The tick is intentionally
        shorter than either old loop: a due window now flushes within
        seconds of elapsing instead of up to a full digest interval,
        while the machine's own gating guarantees a window flushes no
        earlier than before. Participant-mode adaptive windows (T-061)
        deliberately stay entry-triggered (v2.0.1 semantics): their
        flush rides the next inbound message.
        """
        while self._running:
            try:
                await asyncio.sleep(5.0)
                await self._flush_due_buffers()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Adaptive buffer flush error: %s", e)

    async def _flush_due_buffers(self) -> None:
        """Timer side of ALL adaptive buffers (T-183 P2): a2a pass first
        (recovery + idle windows), then silent-mode threads."""
        await self._flush_a2a_digests()
        await self._flush_due_silent_digests()

    async def _flush_due_silent_digests(self) -> None:
        """Flush any silent-mode thread whose digest window has elapsed."""
        for name, thread in list(self._unified_threads.items()):
            if thread.get("mode") != "silent":
                continue
            st = thread.get("_adaptive")
            if not st or st.get("state") != "digesting":
                continue
            # Machine timer pass (T-183 P2): flush-on-idle with the
            # read-only marker; a2a/silent profiles use bridge-agnostic
            # defaults here ("" — no manifest context on the timer side).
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

    async def _flush_a2a_digests(self) -> None:
        """Timer side of the a2a digest (T-061F): recover undelivered
        bundles, then flush idle windows; both defer during a post-flush
        cooldown (T-080 semantics)."""
        for entry in list(self._a2a_pending_entries()):
            await self._dispatch_a2a_bundle(
                entry["peer"], entry["text"],
                bridge=entry.get("bridge", "") or self._a2a_state_bridge(entry["peer"]),
                chat_type=entry.get("chat_type", "direct"),
            )
        if self._a2a_digest_states is None:
            self._load_a2a_digest_states()
        for peer, st in list(self._a2a_digest_states.items()):
            if not isinstance(st, dict) or st.get("state") != "digesting":
                continue
            due = self._buffer_flush(
                st, self._buffer_profile_series(st.get("bridge", "") or ""),
                peer=peer,
            )
            if due is None:
                continue
            self._save_a2a_digest_states()
            if not due:
                continue
            # T-061F: the bundle rides the crash-safe outbox even on the
            # timer path (persist before the hand-off below).
            self._a2a_pending_append(peer, due, st)
            await self._dispatch_a2a_bundle(
                peer, due, bridge=st.get("bridge", ""),
                chat_type=st.get("chat_type", "direct"),
            )

    def _a2a_state_bridge(self, peer: str) -> str:
        """Best-effort bridge provenance for an existing digest state (T-182)."""
        st = (self._a2a_digest_states or {}).get(peer)
        return st.get("bridge", "") if isinstance(st, dict) else ""

    async def _dispatch_a2a_bundle(
        self, peer: str, bundle_text: str,
        bridge: str = "", chat_type: str = "direct",
    ) -> None:
        """Dispatch a flushed a2a bundle to the peer's DM session (T-061F).

        authorization runs inside handle_message (gateway framework), same
        as the direct path. The matching pending-outbox entry is cleared
        after the hand-off.

        T-182 (teknium review on PR #165859): the source is built from the
        REAL bridge — ``<bridge>~<target>`` with the original chat_type —
        not the hardcoded ``a2a~`` prefix. The bridge name rides in the
        digest state (stamped on first message) and in the pending entry.
        Without recorded provenance (pre-2.0.1 states), the legacy
        ``a2a~`` fallback applies.
        """
        if not bridge:
            bridge = self._a2a_state_bridge(peer)
        if bridge:
            routable = f"{bridge}~{peer}"
        else:
            # Legacy fallback for states created before the provenance
            # stamping existed.
            routable = peer if "~" in peer else f"a2a~{peer}"
        source = SessionSource(
            platform=Platform("bridge-adapter"),
            chat_id=routable,
            chat_name=peer,
            chat_type=chat_type or "direct",
            user_id=routable,
            user_name=peer,
        )
        event = MessageEvent(
            text=bundle_text,
            message_type=MessageType.TEXT,
            source=source,
            raw_message={},
            # T-061G: the bundle is an agent-to-agent turn — silence stays
            # legitimate.
            reply_expected=False,
        )
        await self.handle_message(event)
        # hand-off accepted — clear the matching pending entry, newest-first
        entries = self._a2a_pending_entries()
        for i in range(len(entries) - 1, -1, -1):
            entry = entries[i]
            if entry.get("peer") == peer and entry.get("text") == bundle_text:
                del entries[i]
                break
        self._a2a_pending = entries
        if entries:
            self._save_a2a_pending()
        else:
            try:
                self._a2a_pending_path().unlink(missing_ok=True)
            except OSError:
                pass

    # ── Cleanup ─────────────────────────────────────────────────────

    async def _cleanup_loop(self) -> None:
        """Periodically clean up old media and stale outbox files."""
        while self._running:
            try:
                await self._run_cleanup()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug("Cleanup error: %s", e)
            await asyncio.sleep(CLEANUP_INTERVAL)

    async def _run_cleanup(self) -> None:
        """Remove expired claims, old media and stale outbox files.

        The rglob/stat sweep over media/ and outbox/ is blocking I/O — it
        runs in a worker thread via ``asyncio.to_thread`` so the event loop
        is never stalled (T-088). The claim sweep itself is dict work on
        already-loaded state plus one atomic JSON write; keeping it in the
        coroutine preserves the exact ordering with concurrent
        ``_save_pending_claims()`` writers.
        """
        now = time.time()
        if not self._bridge_dir:
            return

        # T-089: sweep expired pending identity claims. Previously expired
        # claims lingered in the dict (and pending_claims.json) until the
        # next confirm attempt happened to touch them; the periodic cleanup
        # purges them proactively so the persistence file does not grow with
        # dead entries.
        expired = [
            claim_id
            for claim_id, claim in self._pending_claims.items()
            if now > claim["expires"]
        ]
        if expired:
            for claim_id in expired:
                del self._pending_claims[claim_id]
            self._save_pending_claims()
            logger.debug("Purged %d expired identity claims", len(expired))

        await asyncio.to_thread(self._run_cleanup_sync)

    def _run_cleanup_sync(self) -> None:
        """Blocking part of the cleanup — runs in a worker thread (T-088).

        The rglob/stat/unlink sweep over media/ and outbox/ is identical to
        the pre-T-088 ``_run_cleanup`` body; it has no ordering dependency
        on the event loop, so running it in a worker thread is equivalent.
        """
        now = time.time()

        # Cleanup media/ files older than MEDIA_CLEANUP_MAX_AGE
        media_root = self._bridge_dir / "media"
        if media_root.exists():
            for f in media_root.rglob("*"):
                if f.is_file():
                    age = now - f.stat().st_mtime
                    if age > MEDIA_CLEANUP_MAX_AGE:
                        try:
                            f.unlink()
                            logger.debug("Cleaned up old media: %s", f)
                        except OSError:
                            pass

        # Cleanup stale outbox JSON files (no wrapper reading them)
        outbox_root = self._bridge_dir / "outbox"
        if outbox_root.exists():
            for f in outbox_root.rglob("*.json"):
                age = now - f.stat().st_mtime
                if age > OUTBOX_CLEANUP_MAX_AGE:
                    try:
                        f.unlink()
                        logger.debug("Cleaned up stale outbox: %s", f)
                    except OSError:
                        pass

    # ── Media helpers ────────────────────────────────────────────────

    def _ensure_media_dirs(self) -> None:
        """Create media/ subdirectory structure for all bridges."""
        if not self._bridge_dir:
            return
        for bridge in self._bridges:
            (self._bridge_dir / "media" / bridge / "incoming").mkdir(
                parents=True, exist_ok=True
            )
            (self._bridge_dir / "media" / bridge / "outgoing").mkdir(
                parents=True, exist_ok=True
            )

    def _resolve_media_path(self, raw_path: str) -> Optional[Path]:
        """Resolve a (possibly relative) attachment path to an absolute path.

        Security (T-069): the resolved path is canonicalized and must stay
        under ``bridge_dir``. Absolute paths and ``../``-traversal that escape
        the bridge directory are rejected (return None) so a crafted
        ``attachments.path`` like ``../../etc/passwd`` cannot be read.
        """
        if not self._bridge_dir:
            return None
        bridge_root = self._bridge_dir.resolve()
        p = Path(raw_path)
        if p.is_absolute():
            resolved = p.resolve()
        else:
            resolved = (self._bridge_dir / raw_path).resolve()
        # Reject anything that escapes the bridge directory (traversal,
        # absolute path pointing elsewhere, symlink out of the tree).
        if not resolved.is_relative_to(bridge_root):
            logger.warning(
                "Rejecting attachment path outside bridge dir: %s (resolved: %s)",
                raw_path, resolved,
            )
            return None
        return resolved

    def _copy_to_media_dir(
        self, bridge: str, source_path: str, msg_id: str, direction: str
    ) -> Optional[str]:
        """Copy a file to ``media/<bridge>/<direction>/<msg_id>-<filename>``.

        Returns the **relative** path (from bridge dir) on success, or None
        if the source file doesn't exist or can't be copied.

        Security (T-070): the source path is canonicalized and must stay under
        ``bridge_dir`` — a crafted ``source_path`` (e.g. from an outbox
        message) cannot copy arbitrary files from outside the bridge tree.
        """
        if not self._bridge_dir:
            return None
        bridge_root = self._bridge_dir.resolve()
        source = Path(source_path)
        if source.is_absolute():
            source_resolved = source.resolve()
        else:
            source_resolved = (self._bridge_dir / source_path).resolve()
        if not source_resolved.is_relative_to(bridge_root):
            logger.warning(
                "Rejecting copy source outside bridge dir: %s (resolved: %s)",
                source_path, source_resolved,
            )
            return None
        if not source_resolved.exists():
            logger.warning("Cannot copy attachment: %s does not exist", source_path)
            return None

        target_dir = self._bridge_dir / "media" / bridge / direction
        target_dir.mkdir(parents=True, exist_ok=True)

        ext = source_resolved.suffix or ""
        target_name = f"{msg_id}-{source_resolved.stem}{ext}"
        target = target_dir / target_name

        try:
            shutil.copy2(str(source_resolved), str(target))
            rel = target.relative_to(self._bridge_dir)
            logger.debug("Copied attachment: %s → %s", source_resolved, target)
            return str(rel)
        except OSError as e:
            logger.error("Failed to copy attachment %s: %s", source_resolved, e)
            return None

    # ── Bridge helpers ───────────────────────────────────────────────

    def _resolve_bridge(self, chat_id: str) -> str:
        """Determine which bridge a chat_id belongs to (defaults to first).

        The bridge-target separator is ``~`` (T-056): a chat_id of the form
        ``<bridge>~<target>`` routes to that bridge if its prefix is
        registered. ``~`` was chosen so it does not collide with any target
        format (email, phone, chat_id) or the platform separator ``:`` used
        by the cron scheduler.
        """
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in self._bridges:
                return prefix
        return self._bridges[0] if self._bridges else "default"

    def _resolve_bridge_or_none(self, chat_id: str) -> Optional[str]:
        """Resolve the bridge for a chat_id, or ``None`` if not routable.

        Unlike :meth:`_resolve_bridge`, this does NOT fall back to a default
        bridge. Returns the bridge only when the ``<bridge>~`` prefix is an
        actually registered bridge (routing fallback / T-053). The bridge-
        target separator is ``~`` (T-056).
        """
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in self._bridges:
                return prefix
        # Bare chat_id without a registered bridge prefix is unroutable
        if not self._bridges:
            return None
        # A bare target with no '~' and exactly one bridge → route to it
        if "~" not in chat_id and len(self._bridges) == 1:
            return self._bridges[0]
        return None

    def _validate_target(self, bridge: str, target: str) -> bool:
        """Validate a target against a bridge's declared target_format.

        Permissive by design: if the bridge has no manifest or declares no
        ``target_format``, we accept anything (the full routing fallback —
        T-053 — decides what happens when validation fails).
        """
        manifest = self._manifests.get(bridge)
        if manifest is None:
            return True  # unknown bridge → permissive
        return manifest.accepts_target(target)

    async def _write_outbox(
        self, bridge: str, chat_id: str, text: str = "",
        attachments: list = None, typing: bool = False,
        reply_to: str = None, thread_id: str = None,
        metadata: dict = None,
    ) -> SendResult:
        """Write a JSON file to the outbox directory.

        ``metadata`` (T-274 P2) rides the outbox JSON's ``metadata`` field —
        mirror copies pass a ``{"dedupe_key": ...}``; plain sends keep ``{}``.
        """
        outbox_dir = self._bridge_dir / "outbox" / bridge
        outbox_dir.mkdir(parents=True, exist_ok=True)

        msg_id = str(uuid.uuid4())
        outbox = {
            "bridge": bridge,
            "id": f"out_{msg_id[:8]}",
            "target": chat_id,
            "text": text,
            "attachments": attachments or [],
            "typing": typing,
            "reply_to": reply_to,
            "thread_id": thread_id,
            "metadata": dict(metadata or {}),
        }

        filepath = outbox_dir / f"{msg_id}.json"
        try:
            # T-096: atomic write — a wrapper reading the outbox sees
            # either the old or the new file, never a torn write.
            self._atomic_write_json(filepath, outbox)
            logger.debug("Wrote outbox: %s", filepath)
            return SendResult(success=True, message_id=outbox["id"])
        except OSError as e:
            logger.error("Failed to write outbox %s: %s", filepath, e)
            return SendResult(success=False, message_id="", error=str(e))

    def _is_mentioned(self, text: str, bridge: str = "") -> bool:
        """Check if the agent is mentioned, using bridge-specific patterns if available."""
        if not text:
            return False
        bc = self._bridge_configs.get(bridge) if bridge else None
        if bc and bc.mention_patterns:
            patterns = self._compile_mention_patterns(bc.mention_patterns)
        else:
            patterns = self._compile_mention_patterns(None)
        return any(p.search(text) for p in patterns)

    def _is_user_allowed(self, bridge: str, user_id: str) -> bool:
        """Authorization check for a sender on a given bridge (T-074).

        Delegates to the per-bridge ``BridgeConfig.is_user_allowed`` so the
        allow-list semantics match what the gateway framework uses for
        normal messages. If no ``BridgeConfig`` is registered for this
        bridge yet (e.g. the registry was reconciled out-of-band), fall
        back to a temporary ``BridgeConfig`` built from the global extra
        dict so the test-suite and ad-hoc setups without a manifest still
        honour ``allow_all`` / ``allowed_users``.

        This is intentionally separate from the framework authz that runs
        inside ``handle_message``: ``/unified`` commands are dispatched
        *before* ``handle_message`` (Z.1733) and have outbound side effects
        (identity-claim sends a code to an arbitrary target; protokoll
        writes artifacts). They must be gated at the dispatch point, not
        rely on the framework gate that never runs for them.
        """
        bc = self._bridge_configs.get(bridge) if bridge else None
        if bc is None:
            bc = BridgeConfig(bridge or "", self._extra)
        return bc.is_user_allowed(user_id)

    @staticmethod
    def _compile_mention_patterns(raw) -> list[re.Pattern]:
        if raw is None or not isinstance(raw, (str, list, tuple)):
            patterns = list(DEFAULT_MENTION_PATTERNS)
        else:
            patterns = _parse_list_option(raw)
        compiled = []
        for p in patterns:
            try:
                compiled.append(re.compile(p, re.IGNORECASE))
            except re.error as exc:
                # One bad pattern must not abort polling for every bridge.
                if p not in _WARNED_BAD_PATTERNS:
                    _WARNED_BAD_PATTERNS.add(p)
                    logger.warning("Ignoring invalid mention pattern %r: %s", p, exc)
        return compiled


# ── Plugin Registration ──────────────────────────────────────────────


def _build_adapter(config):
    return BridgeAdapter(config)


def check_requirements() -> bool:
    return bool(os.getenv("BRIDGE_DIR"))


def validate_config(config) -> bool:
    extra = getattr(config, "extra", {}) or {}
    return bool(extra.get("bridge_dir") or os.getenv("BRIDGE_DIR"))


def _resolve_bridge_dir(pconfig) -> Optional[Path]:
    """Resolve the bridge directory from a PlatformConfig or env."""
    extra = getattr(pconfig, "extra", {}) or {}
    bridge_dir = extra.get("bridge_dir") or os.getenv("BRIDGE_DIR", "").strip()
    return Path(bridge_dir) if bridge_dir else None


async def _standalone_send(pconfig, chat_id, message, thread_id=None,
                           media_files=None, force_document=False) -> dict:
    """Out-of-process cron delivery for the bridge adapter.

    Implements the ``standalone_sender_fn`` contract so ``deliver=bridge-adapter``
    cron jobs can write to the outbox even when the cron process runs separately
    from the gateway (no live adapter). Mirrors ``BridgeAdapter._write_outbox``:
    parses ``<bridge>~<target>``, validates the target against the bridge's
    ``target_format``, and writes a JSON file to ``outbox/<bridge>/``.

    Returns a dict with ``success``/``error`` per the framework contract.
    """
    if not chat_id:
        return {"error": "bridge standalone send: empty chat_id"}

    bridge_dir = _resolve_bridge_dir(pconfig)
    if bridge_dir is None:
        return {"error": "bridge standalone send: BRIDGE_DIR not configured"}

    # Parse <bridge>~<target> (T-056 separator).
    if "~" in chat_id:
        bridge, _, target = chat_id.partition("~")
    else:
        bridge, target = chat_id, chat_id

    # Validate the target against the bridge's declared target_format.
    manifest = None
    manifest_path = bridge_dir / "registry" / f"{bridge}.yaml"
    try:
        if manifest_path.exists():
            manifest = read_manifest(manifest_path)
    except Exception:
        manifest = None
    if manifest is not None and not manifest.accepts_target(target):
        formats = ", ".join(manifest.target_format) or "any"
        return {
            "error": (
                f"Target '{target}' does not match bridge '{bridge}' "
                f"target_format ({formats}). Address as <bridge>~<target>."
            )
        }

    # Write the outbox JSON (same shape as _write_outbox).
    outbox_dir = bridge_dir / "outbox" / bridge
    try:
        outbox_dir.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        return {"error": f"bridge standalone send: cannot create outbox dir: {e}"}

    msg_id = str(uuid.uuid4())
    outbox = {
        "bridge": bridge,
        "id": f"out_{msg_id[:8]}",
        "target": target,
        "text": str(message),
        "attachments": [],
        "typing": False,
        "reply_to": None,
        "thread_id": thread_id,
        "metadata": {},
    }
    filepath = outbox_dir / f"{msg_id}.json"
    try:
        filepath.write_text(json.dumps(outbox, ensure_ascii=False, indent=2), "utf-8")
    except OSError as e:
        return {"error": f"bridge standalone send: write failed: {e}"}
    return {"success": True, "platform": "bridge-adapter", "chat_id": chat_id,
            "message_id": outbox["id"]}


def env_enablement_fn() -> Optional[dict]:
    """Seed PlatformConfig.extra from env vars before adapter construction."""
    bridge_dir = os.getenv("BRIDGE_DIR", "").strip()
    if not bridge_dir:
        return None
    extra = {"bridge_dir": bridge_dir}
    poll_interval = os.getenv("BRIDGE_POLL_INTERVAL", "").strip()
    if poll_interval:
        extra["poll_interval"] = poll_interval
    return extra


def register(ctx):
    """Plugin entry point — called by the Hermes plugin system."""
    ctx.register_platform(
        name="bridge-adapter",
        label="Bridge Adapter",
        adapter_factory=_build_adapter,
        check_fn=check_requirements,
        validate_config=validate_config,
        env_enablement_fn=env_enablement_fn,
        required_env=["BRIDGE_DIR"],
        install_hint="Set BRIDGE_DIR to a directory with inbox/ outbox/ status/ subdirs",
        allowed_users_env="BRIDGE_ALLOWED_USERS",
        allow_all_env="BRIDGE_ALLOW_ALL_USERS",
        cron_deliver_env_var="BRIDGE_HOME_CHANNEL",
        # Out-of-process cron delivery. Without this hook, deliver=bridge-adapter
        # cron jobs fail with "No live adapter" when cron runs separately from
        # the gateway (T-057).
        standalone_sender_fn=_standalone_send,
        max_message_length=MAX_MESSAGE_LENGTH,
        emoji="🔌",
        platform_hint=(
            "You are on a generic text-messaging platform via the Bridge Adapter. "
            "Bridges (imsg, Matrix, Telegram, Talk, ...) self-register as YAML "
            "manifests in <bridge_dir>/registry/. To see which bridges are "
            "registered and their accepted target formats, read those manifest "
            "files (e.g. registry/imsg.yaml has target_format). To send a "
            "message, address the target as <bridge>~<target>, e.g. "
            "imsg~user@example.com for iMessage. Match the target to "
            "the bridge's target_format (email / phone / chat_id). "
            "In unified threads you are a participant, not a bot. Reply only "
            "when you have something to contribute (a question directed at you, "
            "relevant info, a correction, concrete value). When you have "
            "nothing to contribute, reply with NO_REPLY — it is suppressed and "
            "you stay silent."
        ),
    )
