"""Bridge Adapter — Hermes Gateway Platform Plugin.

Polls JSON files from inbox/ directories (written by external services),
dispatches them as MessageEvents to the Gateway, and writes outgoing
messages as JSON files to outbox/ directories.

Package facade: this module re-exports every name that was importable from
the former flat module, so existing imports keep working unchanged.
Behavior lives in the domain modules composed by ``facade.BridgeAdapter``;
see ``adapter/README.md`` for the module map and import rule.
"""

import os  # kept importable as ``adapter.os`` (tests patch os.replace via it)

from .config import (
    A2A_AGENT_SERVICE,
    AGENT_INSTRUCTION_MAX_CHARS,
    AGENT_INSTRUCTION_MAX_LINES,
    BridgeConfig,
    BridgeManifest,
    CLEANUP_INTERVAL,
    DEFAULT_MENTION_PATTERNS,
    DEFAULT_POLL_INTERVAL,
    INBOUND_RULE_KEYS,
    MANIFEST_FIELDS,
    MAX_MESSAGE_LENGTH,
    MEDIA_CLEANUP_MAX_AGE,
    OUTBOX_CLEANUP_MAX_AGE,
    REGISTRY_DIR_NAME,
    REGISTRY_POLL_INTERVAL,
    STATUS_POLL_INTERVAL,
    _WARNED_BAD_PATTERNS,
    _WARNED_MANIFEST_NOTES,
    _now_iso,
    _parse_list_option,
    _qualified_mid,
    _qualified_user_id,
    _raw_mid,
    _safe_manifest_field,
    _warn_manifest_once,
    load_manifest,
    read_manifest,
)
from .funnel import InboxTransaction
from .journal import FlushJournal
from .log import get_logger
from .pipeline import _UNIFIED_CMD_HANDLED
from .plugin import (
    _build_adapter, _resolve_bridge_dir, _standalone_send,
    check_requirements, env_enablement_fn, register, validate_config,
)
from .registry import scan_registry
from .facade import BridgeAdapter

logger = get_logger("facade")

__all__ = [
    "A2A_AGENT_SERVICE",
    "AGENT_INSTRUCTION_MAX_CHARS",
    "AGENT_INSTRUCTION_MAX_LINES",
    "BridgeConfig",
    "BridgeManifest",
    "CLEANUP_INTERVAL",
    "DEFAULT_MENTION_PATTERNS",
    "DEFAULT_POLL_INTERVAL",
    "INBOUND_RULE_KEYS",
    "MANIFEST_FIELDS",
    "MAX_MESSAGE_LENGTH",
    "MEDIA_CLEANUP_MAX_AGE",
    "OUTBOX_CLEANUP_MAX_AGE",
    "REGISTRY_DIR_NAME",
    "REGISTRY_POLL_INTERVAL",
    "STATUS_POLL_INTERVAL",
    "_WARNED_BAD_PATTERNS",
    "_WARNED_MANIFEST_NOTES",
    "_now_iso",
    "_parse_list_option",
    "_qualified_mid",
    "_qualified_user_id",
    "_raw_mid",
    "_safe_manifest_field",
    "_warn_manifest_once",
    "load_manifest",
    "read_manifest",
    "scan_registry", "FlushJournal", "InboxTransaction",
    "BridgeAdapter", "_UNIFIED_CMD_HANDLED", "_build_adapter", "_resolve_bridge_dir",
    "_standalone_send", "check_requirements", "env_enablement_fn", "register",
    "validate_config", "logger", "os",
]
