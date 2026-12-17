"""Compatibility shim for the former processing module.

The adapter implementation lives in ``facade.py`` and ``plugin.py``; this
module only re-exports the names legacy imports expect.
"""

from .facade import BridgeAdapter
from .pipeline import _UNIFIED_CMD_HANDLED
from .plugin import (
    _build_adapter,
    _resolve_bridge_dir,
    _standalone_send,
    check_requirements,
    env_enablement_fn,
    register,
    validate_config,
)

__all__ = [
    "BridgeAdapter", "_UNIFIED_CMD_HANDLED", "_build_adapter",
    "_resolve_bridge_dir", "_standalone_send", "check_requirements",
    "env_enablement_fn", "register", "validate_config",
]
