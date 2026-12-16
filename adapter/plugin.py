"""Plugin module — Hermes entry point for the bridge adapter.

Provides ``register(ctx)`` plus the env/validation hooks and the
out-of-process standalone send path.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path

from .config import MAX_MESSAGE_LENGTH, _safe_manifest_field, read_manifest
from .facade import BridgeAdapter
from .log import get_logger
from .storage import mkdir_private

_log = get_logger("plugin")


def _build_adapter(config):
    return BridgeAdapter(config)


def check_requirements() -> bool:
    return bool(os.getenv("BRIDGE_DIR"))


def validate_config(config) -> bool:
    extra = getattr(config, "extra", {}) or {}
    return bool(extra.get("bridge_dir") or os.getenv("BRIDGE_DIR"))


def _resolve_bridge_dir(pconfig) -> Path | None:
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

    # Parse <bridge>~<target> ( separator).
    if "~" in chat_id:
        bridge, _, target = chat_id.partition("~")
    else:
        bridge, target = chat_id, chat_id

    # The bridge half constructs filesystem paths below (the
    # manifest lookup and the outbox dir) — validate it with the same
    # validator family the manifest loader uses for manifest names
    # so a crafted chat_id cannot traverse outside the bridge dir.
    try:
        bridge = _safe_manifest_field(bridge, "name")
    except ValueError as e:
        return {"error": f"bridge standalone send: invalid bridge name: {e}"}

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
        mkdir_private(outbox_dir)  # owner-only, umask-independent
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


def env_enablement_fn() -> dict | None:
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
