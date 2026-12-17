"""Operator module — the operator gate for privileged read-only modules.

Layer 1 (access). The operator list is read from the environment on every
call (``BRIDGE_OPERATORS``, comma-separated qualified ids ``<bridge>~<id>``)
so a test or a restart can change it without rebuilding the adapter.

Fail-closed by construction: an unset, empty or whitespace-only variable
means nobody is an operator, malformed entries never grant anything and no
input can make this module raise.

Docking points
--------------
* ``Operator.is_operator(qualified_id) -> bool`` — exact-qualified membership.
* ``Operator.require(requester, on_behalf_of=None) -> GateDecision`` — the
  effective requester is derived from the origin:

  - bridge origin (a qualified ``<bridge>~<id>`` requester): the requester
    itself;
  - LLM origin (``llm``): ``on_behalf_of`` when given, otherwise denied —
    a session without a user context can never read operator-only content;
  - cron/system origin: allowed (internal path, no user involved).

Every decision emits ``bridgeadapter://operator: allowed|denied
requester=<r> on_behalf_of=<o>`` through the logging hub.
"""

from __future__ import annotations

from .config import scoped_env
from .contracts import GateDecision
from .log import get_logger

_log = get_logger("operator")

OPERATORS_ENV = "BRIDGE_OPERATORS"
INTERNAL_REQUESTERS = frozenset({"cron", "system"})


def _is_qualified(value) -> bool:
    """True for an exact ``<bridge>~<id>`` id (no surrounding whitespace)."""
    if not isinstance(value, str) or not value:
        return False
    if value != value.strip() or any(ch.isspace() for ch in value):
        return False
    bridge, sep, ident = value.partition("~")
    return bool(sep) and bool(bridge) and bool(ident)


class Operator:
    """Operator gate — see module docstring."""

    def __init__(self, host=None):
        self._host = host

    def operators(self) -> set[str]:
        """The configured operator ids (extra first, then profile-scoped env)."""
        try:
            extra = getattr(self._host, "_extra", None)
            if isinstance(extra, dict) and extra.get("operators") is not None:
                raw = extra.get("operators")
                if isinstance(raw, (list, tuple, set)):
                    entries = [str(e).strip() for e in raw]
                else:
                    entries = [e.strip() for e in str(raw).split(",")]
            else:
                raw = scoped_env(OPERATORS_ENV, "")
                entries = [e.strip() for e in raw.split(",")]
            return {e for e in entries if _is_qualified(e)}
        except Exception:  # noqa: BLE001 - fail closed, never raise
            return set()

    def is_operator(self, qualified_id) -> bool:
        """Exact-qualified operator membership (fail-closed)."""
        try:
            if not _is_qualified(qualified_id):
                return False
            return qualified_id in self.operators()
        except Exception:  # noqa: BLE001 - fail closed, never raise
            return False

    @staticmethod
    def _origin(requester: str) -> str:
        if requester in INTERNAL_REQUESTERS:
            return "internal"
        if requester == "llm" or requester.startswith("llm~"):
            return "llm"
        return "bridge"

    def require(self, requester, on_behalf_of=None) -> GateDecision:
        """Decide whether ``requester`` may use an operator-only module."""
        req = "" if requester is None else str(requester)
        obo = None if on_behalf_of is None else str(on_behalf_of)
        try:
            origin = self._origin(req)
            if origin == "internal":
                allowed = True
            elif origin == "llm":
                allowed = bool(obo) and self.is_operator(obo)
            else:
                allowed = self.is_operator(req)
        except Exception:  # noqa: BLE001 - fail closed, never raise
            allowed = False
        self._log_decision(allowed, req, obo)
        if allowed:
            return GateDecision()
        return GateDecision(drop_reason="not_operator")

    @staticmethod
    def _log_decision(allowed: bool, requester: str, on_behalf_of) -> None:
        try:
            verb = "allowed" if allowed else "denied"
            origin = Operator._origin(requester)
            bridge = requester.partition("~")[0] if origin == "bridge" else "-"
            _log.info(
                "%s origin=%s bridge=%s has_on_behalf_of=%s",
                verb, origin, bridge or "-", bool(on_behalf_of),
            )
            _log.debug(
                "%s requester=%s on_behalf_of=%s",
                verb, requester, on_behalf_of if on_behalf_of else "-",
            )
        except Exception:  # noqa: BLE001 - a log failure never gates traffic
            pass
