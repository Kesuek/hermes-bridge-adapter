"""Registry module — bridge discovery, reconcile, register/unregister and runtime view.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import re
import shutil
from pathlib import Path
from .config import BridgeConfig, BridgeManifest, REGISTRY_POLL_INTERVAL, read_manifest
from .log import get_logger
from .storage import mkdir_private as _mkdir_private

_log = get_logger("registry")


class Registry:
    """Registry — see module docstring."""

    def __init__(self, host, initial_bridges=None):
        self._host = host
        host._bridges = list(initial_bridges or [])
        host._bridge_configs = {}
        host._manifests = {}

    async def _registry_loop(self) -> None:
        """Periodically scan ``registry/`` and reconcile bridges.

        New manifests → register (create dirs, add to ``_bridges``).
        Removed manifests → unregister (cleanup dirs, drop from ``_bridges``).
        The poll/status/cleanup loops iterate over ``self._host._bridges`` directly,
        so changes here take effect on their next cycle without a restart.
        """
        while self._host._running:
            try:
                await self._host._reconcile_registry()
            except asyncio.CancelledError:
                break
            except Exception as e:
                _log.warning("Registry reconcile error: %s", e)
            await asyncio.sleep(REGISTRY_POLL_INTERVAL)

    async def _reconcile_registry(self) -> None:
        """Async wrapper around :meth:`_reconcile_registry_sync`.

        Kept async so the registry loop can ``await`` it; the work itself is
        synchronous (file I/O + in-memory bookkeeping).
        """
        self._host._reconcile_registry_sync()

    def _reconcile_registry_sync(self) -> None:
        """Diff the current registry against ``self._host._bridges`` and apply changes."""
        if not self._host._registry_dir:
            return
        manifests = scan_registry(self._host._registry_dir)

        # New bridges: register any manifest not yet known.
        for name, m in manifests.items():
            if name not in self._host._bridges:
                self._host._register_bridge(name, m)
                _log.info("Bridge '%s' registered (registry)", name)
                continue
            cached = self._host._manifests.get(name)
            if cached is not m and (cached is None or vars(cached) != vars(m)):
                # Manifest edited on disk — restart-free updates are the
                # documented contract (e.g. edited inbound_rules or
                # agent_instructions take effect on the next reconcile).
                # The bridges/config caches swap in place; directories are
                # left alone (no unregister/re-register churn).
                self._host._manifests[name] = m
                self._host._bridge_configs[name] = BridgeConfig(name, self._host._extra, manifest=m)
                _log.info("Bridge '%s' manifest refreshed (registry edit)", name)

        # Removed bridges: drop any known bridge no longer in the registry.
        for name in list(self._host._bridges):
            if name not in manifests:
                self._host._unregister_bridge(name)
                _log.info("Bridge '%s' unregistered (registry rm)", name)

    def _register_bridge(self, name: str, manifest: BridgeManifest) -> None:
        """Register a new bridge: track it and create its directory tree."""
        self._host._bridges.append(name)
        self._host._manifests[name] = manifest
        self._host._bridge_configs[name] = BridgeConfig(name, self._host._extra, manifest=manifest)
        if not self._host._bridge_dir:
            return
        # Create the per-bridge directory tree so the next poll cycle can
        # use it immediately. inbox/outbox are created on demand by the
        # wrapper/adapter, but pre-creating avoids first-cycle races.
        # adapter-created dirs carry no explicit mode — under a
        # permissive umask they would be group/world-accessible. Force
        # owner-only on every leaf (umask-independent, also re-tightens
        # dirs created by older adapter versions).
        for leaf in (
            self._host._bridge_dir / "inbox" / name,
            self._host._bridge_dir / "outbox" / name,
            self._host._bridge_dir / "status" / name,
            self._host._bridge_dir / "media" / name / "incoming",
            self._host._bridge_dir / "media" / name / "outgoing",
        ):
            _mkdir_private(leaf)

    def _unregister_bridge(self, name: str) -> None:
        """Unregister a bridge: drop it and clean up its status/media dirs.

        inbox/outbox are left in place (they may still contain in-flight
        files the wrapper needs to drain); only status/ and media/ are
        removed, since a re-registration would recreate them anyway.
        """
        if name in self._host._bridges:
            self._host._bridges.remove(name)
        self._host._manifests.pop(name, None)
        self._host._bridge_configs.pop(name, None)
        if not self._host._bridge_dir:
            return
        for sub in ("status", "media"):
            d = self._host._bridge_dir / sub / name
            if d.exists():
                shutil.rmtree(d, ignore_errors=True)



def scan_registry(registry_dir: Path) -> dict:
    """Return ``{bridge_name: BridgeManifest}`` from ``*.yaml`` files in ``registry_dir``.

    Missing directory → empty dict. Bad manifests (unreadable, invalid) are
    skipped with a warning rather than aborting the whole scan, so one
    broken manifest cannot take down all bridges.
    """
    result: dict[str, BridgeManifest] = {}
    if not registry_dir.exists():
        return result
    for f in sorted(registry_dir.glob("*.yaml")):
        try:
            m = read_manifest(f)
        except (OSError, ValueError) as e:
            _log.warning("Bad manifest %s: %s", f, e)
            continue
        result[m.name] = m
    return result
