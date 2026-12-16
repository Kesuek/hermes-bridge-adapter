"""Auth module — first eligibility gate for externally arrived messages.

Docking point: ``Auth(host).check(envelope) -> GateDecision``.

The check runs ONLY for bridge-origin envelopes. Internal origins (llm,
cron, unified) already passed their own entry point and never call this
gate. The allowlist is exact-qualified (``bridge~sender``) and fail-closed:
a missing predicate, a missing sender, or a raised error all drop.
"""

from __future__ import annotations

from .config import _qualified_user_id
from .contracts import Envelope, GateDecision
from .log import get_logger

_log = get_logger("auth")


class Auth:
    """Bridge-origin authorization gate (the core gateway stays authoritative)."""

    def __init__(self, host):
        self._host = host

    def check(self, envelope: Envelope) -> GateDecision:
        if getattr(envelope, "origin", "bridge") != "bridge":
            return GateDecision()
        bridge = getattr(envelope, "bridge", "") or ""
        sender = getattr(envelope, "sender", "") or ""
        if not sender:
            return GateDecision(drop_reason="unauthorized")
        qualified = _qualified_user_id(bridge, sender)
        try:
            allowed = bool(self._host._is_user_allowed(bridge, qualified))
        except Exception as exc:  # fail-closed on any allowlist failure
            _log.warning(
                "authorization check failed for %s on %s: %s",
                qualified, bridge, exc)
            allowed = False
        if not allowed:
            _log.info(
                "unauthorized bridge sender %s on %s — dropped",
                sender, bridge)
            return GateDecision(drop_reason="unauthorized")
        return GateDecision()
