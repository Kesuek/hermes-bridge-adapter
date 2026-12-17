"""Plugin module — Hermes entry point for the bridge adapter.

Provides ``register(ctx)`` plus the env/validation hooks and the
out-of-process standalone send path.
"""

from __future__ import annotations

import weakref
from pathlib import Path

from .config import MAX_MESSAGE_LENGTH, extra_or_scoped_env, scoped_env
from .facade import BridgeAdapter
from .log import get_logger

_log = get_logger("plugin")

# Live adapters built through the plugin factory, for plugin tools that need
# to reach the adapter serving the current session.
_LIVE_ADAPTERS: weakref.WeakSet = weakref.WeakSet()

_NO_ADAPTER_TEXT = "No active Bridge Adapter for this session."
_BAD_MODULE_TEXT = "Unknown bridge inspect module; use 'quarantine' or 'infobox'."

_BRIDGE_INSPECT_SCHEMA = {
    "name": "bridge_inspect",
    "description": (
        "Read-only, operator-gated inspection of the Bridge Adapter. "
        "Use module='quarantine' with query 'list', 'show <qid>' or "
        "'log <qid>'; or module='infobox' with query "
        "'list [since <seq>] [limit <n>]' or 'show <seq>'. "
        "The acting user is taken from the current bridge session and "
        "must be configured as an operator."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "module": {
                "type": "string",
                "enum": ["quarantine", "infobox"],
                "description": "System module to inspect.",
            },
            "query": {
                "type": "string",
                "description": "Read-only query text for the selected module.",
            },
        },
        "required": ["module", "query"],
    },
}


def _build_adapter(config):
    adapter = BridgeAdapter(config)
    _LIVE_ADAPTERS.add(adapter)
    return adapter


def check_requirements() -> bool:
    return bool(scoped_env("BRIDGE_DIR", "", external_fallback=True))


def validate_config(config) -> bool:
    extra = getattr(config, "extra", {}) or {}
    return bool(extra_or_scoped_env(extra, "bridge_dir", "BRIDGE_DIR"))


def _resolve_bridge_dir(pconfig) -> Path | None:
    """Resolve the bridge directory from PlatformConfig extra or scoped env."""
    extra = getattr(pconfig, "extra", {}) or {}
    bridge_dir = extra_or_scoped_env(extra, "bridge_dir", "BRIDGE_DIR")
    return Path(bridge_dir) if bridge_dir else None


async def _standalone_send(pconfig, chat_id, message, thread_id=None,
                           media_files=None, force_document=False) -> dict:
    """Out-of-process cron delivery for the bridge adapter.

    Thin client over the standalone module: builds the internal cron
    envelope and routes it through the shared command parser and router.
    Returns a dict with ``success``/``error`` per the framework contract.
    """
    if not chat_id:
        return {"error": "bridge standalone send: empty chat_id"}

    bridge_dir = _resolve_bridge_dir(pconfig)
    if bridge_dir is None:
        return {"error": "bridge standalone send: BRIDGE_DIR not configured"}

    from .standalone import Standalone

    extra = getattr(pconfig, "extra", {}) or {}
    return await Standalone(bridge_dir, extra=extra).deliver(
        chat_id, message, thread_id=thread_id,
        media_files=media_files, force_document=force_document,
    )


def env_enablement_fn() -> dict | None:
    """Seed PlatformConfig.extra from profile-scoped env vars."""
    try:
        from gateway.platforms._shared import seed_extra_from_env
        seed = seed_extra_from_env((
            ("BRIDGE_DIR", "bridge_dir", None),
            ("BRIDGE_POLL_INTERVAL", "poll_interval", None),
        ))
    except Exception:
        seed = {}
        bridge_dir = scoped_env("BRIDGE_DIR", "", external_fallback=True)
        if bridge_dir:
            seed["bridge_dir"] = bridge_dir
        poll_interval = scoped_env("BRIDGE_POLL_INTERVAL", "", external_fallback=True)
        if poll_interval:
            seed["poll_interval"] = poll_interval
    return seed or None


def _normalize_profile(value) -> str | None:
    name = str(value).strip() if value is not None else ""
    return None if name in ("", "default") else name


def _session_env(name: str):
    try:
        from gateway.session_context import get_session_env
    except Exception:  # noqa: BLE001 - plugin stays importable without gateway
        return None
    try:
        return get_session_env(name)
    except Exception:  # noqa: BLE001
        return None


def _select_live_adapter():
    live = [adapter for adapter in list(_LIVE_ADAPTERS) if adapter is not None]
    if not live:
        return None
    profile = _normalize_profile(_session_env("HERMES_SESSION_PROFILE"))
    matching = [
        adapter for adapter in live
        if _normalize_profile(getattr(adapter, "_owner_profile", None)) == profile
    ]
    if len(matching) == 1:
        return matching[0]
    return None


def _session_on_behalf_of() -> str | None:
    for key in ("HERMES_SESSION_ACTOR_ID", "HERMES_SESSION_USER_ID"):
        value = _session_env(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _bridge_inspect_handler(args: dict | None = None) -> str:
    """Handle ``bridge_inspect`` without trusting any caller-supplied identity."""
    if not isinstance(args, dict):
        args = {}
    module = str(args.get("module") or "").strip().lower()
    query = str(args.get("query") or "")
    adapter = _select_live_adapter()
    if adapter is None:
        return _NO_ADAPTER_TEXT
    if module == "quarantine":
        method = "system_query"
    elif module == "infobox":
        method = "infobox_query"
    else:
        return _BAD_MODULE_TEXT
    on_behalf_of = _session_on_behalf_of()
    try:
        return getattr(adapter, method)(
            query, on_behalf_of=on_behalf_of, requester="llm")
    except Exception:  # noqa: BLE001 - fail closed, never leak internals
        _log.warning("bridge_inspect failed (module=%s)", module)
        return "Bridge inspection failed."


def _bridge_inspect_available() -> bool:
    return any(adapter is not None for adapter in list(_LIVE_ADAPTERS))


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
        # the gateway .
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
    register_tool = getattr(ctx, "register_tool", None)
    if callable(register_tool):
        register_tool(
            name="bridge_inspect",
            toolset="bridge-adapter",
            schema=_BRIDGE_INSPECT_SCHEMA,
            handler=_bridge_inspect_handler,
            description=_BRIDGE_INSPECT_SCHEMA["description"],
            emoji="\U0001f50d",
            check_fn=_bridge_inspect_available,
            default_platforms=("bridge-adapter",),
        )
