"""Router module — the single owner of the destination address grammar.

Docking points:

* ``Router.resolve(target_raw) -> Target`` — parse one address into a
  destination scope (``bridge`` | ``unified`` | ``llm`` | ``drop``) and
  validate bridge membership plus the manifest's ``target_format``.
* ``Router.decide(copy) -> RouteDecision`` — map one resolved target (or a
  fan-out copy carrying one) to its destination class (``user`` | ``llm`` |
  ``unified`` | ``drop``).

The router is pure: it reads the registry/manifest view from its host and
never writes state, sends messages or touches the filesystem.
"""

from __future__ import annotations

from .contracts import Copy, RouteDecision, Target
from .log import get_logger

_log = get_logger("router")

# System-scope modules (v1: read-only quarantine queries).
SYSTEM_MODULES = frozenset({"quarantine", "infobox"})


class Router:
    """Address grammar and per-copy destination decision."""

    def __init__(self, host):
        self._host = host

    def _known_bridge(self, bridge: str) -> bool:
        bridges = getattr(self._host, "_bridges", None) or []
        manifests = getattr(self._host, "_manifests", None) or {}
        return bool(bridge) and (bridge in bridges or bridge in manifests)

    def _validate_target(self, bridge: str, target: str) -> bool:
        """Manifest ``target_format`` check (permissive without a manifest)."""
        manifests = getattr(self._host, "_manifests", None) or {}
        manifest = manifests.get(bridge) if manifests else None
        if manifest is None:
            return True
        return bool(manifest.accepts_target(target))

    def _unknown_bridge_detail(self, raw: str) -> str:
        bridges = getattr(self._host, "_bridges", None) or []
        return (
            f"Target '{raw}' is not routable: bridge prefix "
            f"unknown. Registered bridges: "
            f"{', '.join(bridges) or '(none)'}. "
            f"Address as <bridge>~<target>, e.g. imsg~user@example.com."
        )

    def _format_detail(self, raw: str, bridge: str, target: str) -> str:
        manifests = getattr(self._host, "_manifests", None) or {}
        manifest = manifests.get(bridge)
        formats = ", ".join(manifest.target_format) if manifest else "any"
        return (
            f"Target '{raw}' is not routable: '{target}' does "
            f"not match bridge '{bridge}' target_format ({formats}). "
            f"Use a valid target for this bridge."
        )

    def resolve(self, target_raw: str | None) -> Target:
        """Parse and validate one raw destination address."""
        raw = (target_raw or "").strip()
        if raw == "" or raw == "llm":
            return Target(scope="llm")
        if raw.startswith("system~"):
            name = raw.split("~", 1)[1].strip()
            if not name:
                _log.warn("invalid target: empty system module")
                _log.debug("invalid target %r: empty system module", raw)
                return Target(
                    scope="drop", drop_reason="invalid_target",
                    detail=f"Target '{raw}' is not routable: empty system module.",
                )
            if name not in SYSTEM_MODULES:
                _log.warn("invalid target: unknown system module")
                _log.debug("invalid target %r: unknown system module %r", raw, name)
                return Target(
                    scope="drop", drop_reason="invalid_target",
                    detail=(
                        f"Target '{raw}' is not routable: unknown system "
                        f"module '{name}'. Available: "
                        f"{', '.join(sorted(SYSTEM_MODULES))}."
                    ),
                )
            return Target(scope="system", module=name, session=raw)
        if raw.startswith("unified~"):
            name = raw.split("~", 1)[1].strip()
            if not name:
                _log.warn("invalid target: empty unified thread name")
                _log.debug("invalid target %r: empty unified thread name", raw)
                return Target(
                    scope="drop", drop_reason="invalid_target",
                    detail=f"Target '{raw}' is not routable: empty unified thread name.",
                )
            return Target(scope="unified", thread=name, session=raw)
        if "~" in raw:
            bridge, _, target = raw.partition("~")
            if not bridge or not target:
                _log.warn("invalid target: malformed address")
                _log.debug("invalid target %r: malformed address", raw)
                return Target(
                    scope="drop", drop_reason="invalid_target",
                    detail=f"Target '{raw}' is not routable: malformed address.",
                )
            if not self._known_bridge(bridge):
                detail = self._unknown_bridge_detail(raw)
                _log.warn("invalid target: unknown bridge prefix")
                _log.debug("invalid target %r: unknown bridge %r", raw, bridge)
                return Target(
                    scope="drop", drop_reason="invalid_target", detail=detail)
            if not self._validate_target(bridge, target):
                detail = self._format_detail(raw, bridge, target)
                _log.warn("invalid target: format mismatch on bridge %r", bridge)
                _log.debug(
                    "invalid target %r: format mismatch on bridge %r",
                    raw, bridge)
                return Target(
                    scope="drop", drop_reason="invalid_target", detail=detail)
            return Target(
                scope="bridge", bridge=bridge, recipient=target, session=raw)
        detail = self._unknown_bridge_detail(raw)
        _log.warn("invalid target: no bridge prefix")
        _log.debug("invalid target %r: no bridge prefix", raw)
        return Target(scope="drop", drop_reason="invalid_target", detail=detail)

    def resolve_bridge_or_none(self, chat_id: str) -> str | None:
        """Return the registered bridge prefix for a raw address, or None.

        Compatibility helper for the platform API: a qualified
        ``<bridge>~<target>`` must name a registered bridge; a bare target
        is accepted only when exactly one bridge is registered.
        """
        bridges = getattr(self._host, "_bridges", None) or []
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in bridges:
                return prefix
        if not bridges:
            return None
        if "~" not in chat_id and len(bridges) == 1:
            return bridges[0]
        return None

    def resolve_bridge(self, chat_id: str) -> str:
        """Bridge prefix for a chat id (first registered bridge fallback)."""
        bridges = getattr(self._host, "_bridges", None) or []
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in bridges:
                return prefix
        return bridges[0] if bridges else "default"

    def decide(self, copy_or_target) -> RouteDecision:
        """Map one resolved target (or a fan-out ``Copy``) to its class."""
        if isinstance(copy_or_target, Copy):
            target = copy_or_target.target
            chat_type = copy_or_target.envelope.chat_type
        else:
            target = copy_or_target
            chat_type = "direct"
        if not isinstance(target, Target):
            return RouteDecision(
                kind="drop", drop_reason="invalid_target",
                detail="router.decide expected a Target or Copy",
            )
        if target.scope == "bridge":
            return RouteDecision(
                kind="user", bridge=target.bridge, target=target.recipient,
                chat_type=chat_type,
            )
        if target.scope == "llm":
            return RouteDecision(
                kind="llm", target="llm", chat_type=chat_type)
        if target.scope == "system":
            return RouteDecision(
                kind="system", target=target.module, chat_type=chat_type)
        if target.scope == "unified":
            return RouteDecision(
                kind="unified", unified_thread=target.thread,
                chat_type=chat_type,
            )
        return RouteDecision(
            kind="drop", drop_reason=target.drop_reason or "invalid_target",
            detail=target.detail, chat_type=chat_type,
        )
