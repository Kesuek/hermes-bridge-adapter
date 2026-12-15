"""Configuration and manifest layer for the bridge adapter package.

Holds the module-wide constants, the shared helpers, ``BridgeManifest``
with its loaders (``load_manifest`` / ``read_manifest``) and
``BridgeConfig``. Every other package module imports the names it needs
from here — this module must not import sibling modules.
"""



import ast
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
try:
    import hermes_yaml as yaml_mod
except ImportError:  # Hermes releases before hermes_yaml shipped
    import yaml as yaml_mod




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")

DEFAULT_POLL_INTERVAL = 1.0  # seconds
MAX_MESSAGE_LENGTH = 4000
MEDIA_CLEANUP_MAX_AGE = 86400  # 24h
OUTBOX_CLEANUP_MAX_AGE = 3600  # 1h
CLEANUP_INTERVAL = 300  # 5min
STATUS_POLL_INTERVAL = 60  # 1min
REGISTRY_POLL_INTERVAL = 5.0  # seconds
REGISTRY_DIR_NAME = "registry"
MANIFEST_FIELDS = ["name", "service", "host", "target_format", "capabilities"]
# whitelist for the manifest-declared ``inbound_rules`` echo hook.
# Drop-only by design — a wrapper may narrow what reaches the core, never
# widen what is authorized (authorization stays core-owned, no hook).
INBOUND_RULE_KEYS = ("echo_marker", "drop_empty_from", "drop_own_sender")
# The manifest service type for agent-to-agent transports: agents may
# intentionally stay silent (NO_REPLY), so these turns carry
# reply_expected=False instead of the human-chat default (unknown → silence
# gets rejected with an auto notice, whose delivery the a2a-service then
# mirrors back — the double-echo loop).
A2A_AGENT_SERVICE = "a2a-service"
# caps for manifest agent_instructions (operator context, fails
# soft: overflow warns once and truncates — never blocks registration).
AGENT_INSTRUCTION_MAX_LINES = 3
AGENT_INSTRUCTION_MAX_CHARS = 500
_WARNED_MANIFEST_NOTES: set = set()


def _warn_manifest_once(key, msg: str, *args) -> None:
    """Warn once per manifest+issue pair (registry polls re-parse often)."""
    if key in _WARNED_MANIFEST_NOTES:
        return
    _WARNED_MANIFEST_NOTES.add(key)
    logger.warning(msg, *args)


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
    routing check; the full fallback logic lives in ``send``).
    """

    def __init__(
        self,
        name: str,
        service: str = "",
        host: str = "",
        target_format: list | None = None,
        capabilities: list | None = None,
        inbound_rules: dict | None = None,
        agent_instructions: list | None = None,
    ):
        self.name = name
        self.service = service or name
        self.host = host or ""
        self.target_format = list(target_format) if target_format else []
        self.capabilities = list(capabilities) if capabilities else []
        # manifest-declared ingest echo rules (drop-only). Defaults
        # to empty — a manifest without rules behaves exactly like before.
        self.inbound_rules = dict(inbound_rules) if inbound_rules else {}
        # optional operator instructions that ride on the NORMAL
        # per-bridge dispatch footer only (unified threads are exempt).
        self.agent_instructions = list(agent_instructions) if agent_instructions else []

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
    """Reject path separators, dot components or traversal in a manifest field.

    Manifest fields like ``service`` are identifiers, not paths. A value
    with ``..``, a bare ``.`` component or a path separator (``/``, ``\\\\``) could be used to name
    a bridge with a traversal string that later flows into filesystem
    construction (e.g. status/ or media/ paths built from the bridge name,
    or downstream tools that treat ``service`` as a path). Reject such
    values by raising ValueError so ``scan_registry`` skips the manifest.

    ``host`` is exempt: it is a network endpoint (``https://…``),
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
    # Reject path separators, traversal components and bare dot
    # components: the value lands in filesystem paths (status/ and
    # media/<name> subtrees, delivery_receipts/<name>.jsonl) — '.' would
    # resolve a <name> subtree onto the shared root and an unregister
    # would rmtree that root (every bridge's data with it).
    if ("/" in value or "\\" in value or ".." in value
            or value.strip() == "."):
        raise ValueError(
            f"Manifest field {field!r} must not contain path separators, "
            f"dot components or traversal (got {value!r})"
        )
    return value


def _mkdir_private(path: Path) -> None:
    """Create ``path`` with guaranteed owner-only permissions.

    ``path.mkdir()`` without a mode derives permissions from the process
    umask: an adapter launched under a permissive umask would create the
    per-bridge data directories group/world-accessible. Every directory
    this helper CREATES — the leaf and each missing intermediate — is
    chmod'ed 0700 right away (a writable parent would let a local user
    rename or replace the private leaf); pre-existing directories are
    left untouched (shared roots stay shared). ``chmod`` AFTER mkdir is
    umask-independent (unlike ``mkdir(mode=...)``, whose mode is AND-ed
    with the umask) and the leaf is re-tightened on every call, so dirs
    created by older adapter versions are closed the next time they are
    used.
    """
    missing: list[Path] = []
    cur = path
    while True:
        if cur.exists():
            break
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    for d in reversed(missing):
        # mode is AND-ed with the umask — under umask 000 the directory is
        # created owner-only directly (no briefly-permissive window);
        # the explicit chmod keeps the guarantee umask-independent.
        d.mkdir(mode=0o700, exist_ok=True)
        os.chmod(d, 0o700)
    os.chmod(path, 0o700)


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
    # the name is a filesystem component — the reconcile loop builds
    # inbox/outbox/status/media/<name> subtrees (and rmtree's status/media on
    # unregister), delivery writes delivery_receipts/<name>.jsonl, and the
    # name comes from the YAML *content*, not the file's own registry/
    # filename. Validate it like every other path-bound identifier so a
    # traversal name from a compromised wrapper (or an operator typo) cannot
    # escape bridge_dir. The ValueError makes scan_registry skip the
    # manifest → the bridge stays unregistered and no directories are made.
    try:
        name = _safe_manifest_field(name, "name")
    except ValueError as e:
        raise ValueError(
            f"Manifest name contains path separator or traversal — {e}"
        ) from None

    def _as_list(key):
        val = data.get(key)
        if val is None:
            return []
        if isinstance(val, (list, tuple)):
            return [str(v) for v in val]
        # scalar → single-element list
        return [str(val)]

    def _as_inbound_rules(raw) -> dict:
        """Parse + validate manifest ``inbound_rules``.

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

    def _as_agent_instructions(raw) -> list:
        """Parse + cap manifest ``agent_instructions``.

        Accepts a single string (newlines split into lines) or a list of
        strings. Capped at ``AGENT_INSTRUCTION_MAX_LINES`` lines and
        ``AGENT_INSTRUCTION_MAX_CHARS`` total characters (joined for the
        footer) — overflow warns once per bridge and truncates. This is
        operator- / wrapper-owned context, never an authorization artifact.
        """
        if raw is None:
            return []
        if isinstance(raw, str):
            raw = raw.splitlines()
        if not isinstance(raw, (list, tuple)):
            raise ValueError(
                "Manifest 'agent_instructions' must be a string or a list "
                f"of strings, got {type(raw).__name__}"
            )
        lines = [str(v).strip() for v in raw]
        lines = [v for v in lines if v]
        if len(lines) > AGENT_INSTRUCTION_MAX_LINES:
            _warn_manifest_once(
                (name, "instr-lines"),
                "Manifest agent_instructions: %d lines > cap %d — the rest "
                "is truncated (bridge %r)",
                len(lines), AGENT_INSTRUCTION_MAX_LINES, name,
            )
            lines = lines[:AGENT_INSTRUCTION_MAX_LINES]
        total = 0
        kept: list = []
        for v in lines:
            if total + len(v) > AGENT_INSTRUCTION_MAX_CHARS:
                _warn_manifest_once(
                    (name, "instr-chars"),
                    "Manifest agent_instructions: total > %d chars — "
                    "truncated (bridge %r)",
                    AGENT_INSTRUCTION_MAX_CHARS, name,
                )
                break
            kept.append(v)
            total += len(v)
        return kept

    return BridgeManifest(
        name=name,
        service=_safe_manifest_field(str(data.get("service", "")).strip(), "service"),
        host=_safe_manifest_field(str(data.get("host", "")).strip(), "host"),
        target_format=_as_list("target_format"),
        capabilities=_as_list("capabilities"),
        inbound_rules=_as_inbound_rules(data.get("inbound_rules")),
        agent_instructions=_as_agent_instructions(data.get("agent_instructions")),
    )


def read_manifest(path: Path) -> BridgeManifest:
    """Read and parse a manifest YAML file from ``path``."""
    with open(path, "r", encoding="utf-8") as f:
        return load_manifest(yaml_mod.safe_load(f) or {})


def _qualified_user_id(bridge: str, user_id: str) -> str:
    """Return the bridge-qualified sender id (``<bridge>~<id>``).

    Mirrors the routable chat_id convention: a sender on the mail
    bridge becomes ``mail~sender@example.com``, an iMessage handle
    ``imsg~user@example.com``. This is what the gateway allowlist
    matches against, so operators can authorize per bridge. Already-qualified
    ids (and an empty bridge) pass through unchanged — idempotent.
    """
    uid = str(user_id or "")
    if not uid or not bridge or "~" in uid:
        return uid
    return f"{bridge}~{uid}"


def _qualified_mid(bridge: str, mid: str) -> str:
    """Return the bridge-qualified message id (``<bridge>~<mid>``).

    Same identity convention as :func:`_qualified_user_id`: a wrapper-local
    id is only unique per bridge, so the buffer state, the protocol
    collection, the flush journal and the dedupe ledger all store and
    compare the qualified form. Idempotent — an already-qualified id and an
    empty id pass through unchanged. This is the STORED-value normaliser
    (legacy state may already carry a qualified id).
    """
    return _qualified_user_id(bridge, mid)


def _raw_mid(bridge: str, raw: str) -> str:
    """Qualify a RAW wrapper-local message id with its actual bridge.

    Unlike the stored-value normaliser this ALWAYS prefixes the bridge: a
    raw local id may itself contain ``~`` (e.g. ``part~1``), and
    "contains a tilde" is no evidence of prior qualification — treating it
    as qualified would give the same local id on two bridges one shared
    state identity. An empty id and an empty bridge pass through.
    """
    mid = str(raw or "")
    if not mid or not bridge:
        return mid
    return f"{bridge}~{mid}"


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

        Catalog review on PR #165859 (2026-12-08): match semantics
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

