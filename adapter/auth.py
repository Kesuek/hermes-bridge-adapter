"""Auth module — eligibility predicate for bridge-origin messages.

Docking points: ``Auth(host).check(envelope) -> GateDecision`` and
``Auth.is_allowed(bridge, sender) -> bool``.

The check runs ONLY for bridge-origin envelopes. Internal origins (llm,
cron, unified) already passed their own entry point and never call this
module. The allowlist is exact-qualified (``bridge~sender``) and
fail-closed: a missing predicate, a missing sender, or a raised error
yield "not allowed".

Authorization is a side-effect gate, never an adapter-level drop: an
unauthorized bridge message must still fall through to the core gateway
so the gateway gate can decide (pairing / decline). The adapter consults
this predicate before commands, unified relay, protocol collection and
buffering, but does not discard the normal message path.
"""

from __future__ import annotations

from .config import BridgeConfig, _qualified_user_id
from .contracts import Envelope, GateDecision
from .log import get_logger

_log = get_logger("auth")


class Auth:
    """Bridge-origin authorization gate (the core gateway stays authoritative)."""

    def __init__(self, host):
        self._host = host

    def _is_user_allowed(self, bridge: str, user_id: str) -> bool:
        """Allowlist predicate delegated to the per-bridge BridgeConfig."""
        manifests = getattr(self._host, "_manifests", None) or {}
        manifest = manifests.get(bridge) if bridge else None
        bc = BridgeConfig(
            bridge or "", getattr(self._host, "_extra", {}) or {},
            manifest=manifest)
        return bc.is_user_allowed(user_id)

    def is_allowed(self, bridge: str, sender: str) -> bool:
        """Fail-closed allowlist predicate for one bridge-local sender."""
        if not sender:
            return False
        qualified = _qualified_user_id(bridge, sender)
        try:
            return bool(self._host._is_user_allowed(bridge, qualified))
        except Exception as exc:  # fail-closed on any allowlist failure
            _log.warn(
                "authorization check failed on %s: %s", bridge, exc)
            _log.debug(
                "authorization check failed for %s on %s: %s",
                qualified, bridge, exc)
            return False

    def check(self, envelope: Envelope) -> GateDecision:
        """Authorization signal for one envelope (bridge-origin only)."""
        if getattr(envelope, "origin", "bridge") != "bridge":
            return GateDecision()
        bridge = getattr(envelope, "bridge", "") or ""
        sender = getattr(envelope, "sender", "") or ""
        if not self.is_allowed(bridge, sender):
            return GateDecision(drop_reason="unauthorized")
        return GateDecision()
