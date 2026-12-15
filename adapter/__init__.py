"""Bridge Adapter — Hermes Gateway Platform Plugin.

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

Package facade (module split, step B): the flat ``adapter.py`` module became this
package. This module re-exports every name that was importable from the flat
module, so existing imports keep working unchanged. Behavior lives in the
mixins (ingress / buffers / unified / delivery) plus the core class in
``processing``; all state stays in ``BridgeAdapter.__init__``.
"""

import logging  # facade logger below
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
from .ingress import IngressMixin, scan_registry
from .buffers import BuffersMixin
from .journal import FlushJournal
from .funnel import FunnelMixin, InboxTransaction
from .unified import UnifiedMixin
from .delivery import DeliveryMixin
from .processing import (BridgeAdapter, _UNIFIED_CMD_HANDLED, _build_adapter, _resolve_bridge_dir, _standalone_send, check_requirements, env_enablement_fn, register, validate_config)

logger = logging.getLogger("adapter")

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
    "scan_registry", "IngressMixin", "BuffersMixin", "FlushJournal", "FunnelMixin", "InboxTransaction", "UnifiedMixin", "DeliveryMixin",
    "BridgeAdapter", "_UNIFIED_CMD_HANDLED", "_build_adapter", "_resolve_bridge_dir",
    "_standalone_send", "check_requirements", "env_enablement_fn", "register",
    "validate_config", "logger", "os",
]
