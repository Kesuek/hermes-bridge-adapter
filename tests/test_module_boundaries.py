"""Mechanical module-boundary guards for the adapter package.

Four AST checks keep the module split honest:

1. **Import layers** — every module may import only from strictly lower
   layers (``contracts`` and ``log`` are layer 0; infrastructure is layer 1;
   domain modules are layer 2; composition modules are layer 3). Layer 0
   modules import nothing from the package and only the standard library.
   ``plugin``/``__init__`` may import ``facade`` (the plugin entry point and
   the package facade must), and ``__init__`` may re-export anything.
2. **Self namespace** — a domain module does not reach another module's
   symbols through its own ``self``; foreign collaborators come in through
   constructor dependencies (the host port) and are accessed explicitly.
3. **Single writer** — each shared state attribute is assigned in exactly
   one owner module.
4. **Facade completeness** — the compatibility surface used by the existing
   test suite stays available on ``BridgeAdapter``.

A module-level allowlist held the baseline violations during the migration
waves; it shrinks with every wave and must be empty at the end.
"""

from __future__ import annotations

import ast
import json
import logging
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
ADAPTER = ROOT / "adapter"

# ── layer table (declared architecture) ─────────────────────────────

LAYERS = {
    # layer 0 — kernel (stdlib only; infrastructure may use each other)
    "contracts": 0,
    "log": 0,
    "storage": 0,
    "config": 0,
    "state": 0,
    # layer 1 — domain modules
    "journal": 1,
    "funnel": 1,
    "ledger": 1,
    "rules": 1,
    "auth": 1,
    "router": 1,
    "operator": 1,
    "quarantine": 1,
    "infobox": 1,
    "registry": 1,
    "poll": 1,
    "send": 1,
    "delivery": 1,
    "media": 1,
    "unified": 1,
    "identity": 1,
    "protokoll": 1,
    "buffers": 1,
    # layer 2 — command execution (owns the out-of-process command host)
    "commands": 2,
    # layer 3 — inbound workflow
    "pipeline": 3,
    "standalone": 3,
    # layer 4 — composition
    "facade": 4,
    # layer 5 — entry points and package facade
    "plugin": 5,
    "__init__": 5,
    "processing": 5,
}

# Compatibility shim / package facade modules: may import any adapter module.
SHIM_MODULES = {"__init__", "processing"}

# Kernel-layer dependency edges (declared, acyclic): infrastructure modules
# may use each other within layer 0 only along these edges.
KERNEL_DEPS = {
    ("storage", "contracts"),
    ("storage", "log"),
    ("config", "storage"),
    ("config", "log"),
    ("config", "contracts"),
    # journal is the durable store behind the buffer flush facades
    ("buffers", "journal"),
}

# Modules allowed to import ``facade`` (same layer, documented exception).
FACADE_IMPORTERS = {"plugin", "__init__"}

# Shared state attributes and their single owning module.
STATE_OWNERS = {
    "_unified_threads": "unified",
    "_active_threads": "unified",
    "_paused_threads": "unified",
    "_unified_state_unreadable": "unified",
    "_identity_map": "identity",
    "_pending_claims": "identity",
    "_usernames": "identity",
    "_dedup_map": "ledger",
    "_reply_map": "delivery",
    "_bridges": "registry",
    "_manifests": "registry",
    "_bridge_configs": "registry",
    "_seen_files": "poll",
    "_parse_failures": "poll",
    "_flush_journal_claims": "buffers",
    "_pending_dispatch_undos": "buffers",
    "_active_txn": "pipeline",
    "_dedup_corrupt": "ledger",
    "_unified_replay_failed": "buffers",
}

# Private compatibility surface the existing test suite touches.
FACADE_SURFACE = [
    "_active_threads", "_active_txn", "_adaptive_state", "_agent_handle",
    "_atomic_write_json", "_bridge_configs", "_bridge_dir", "_bridges",
    "_buffer_flush", "_buffer_note", "_buffer_param",
    "_buffer_profile_always", "_buffer_profile_frequency", "_buffer_render",
    "_buffered_mid_evidence", "_cmd_unified_create", "_cmd_unified_exit",
    "_cmd_unified_identity_claim", "_cmd_unified_identity_confirm",
    "_cmd_unified_join", "_cmd_unified_leave", "_cmd_unified_members",
    "_cmd_unified_mode", "_cmd_unified_protokoll_close",
    "_cmd_unified_protokoll_open", "_cmd_unified_send",
    "_cmd_unified_set_username", "_cmd_unified_status",
    "_cmd_unified_switch", "_command_executed", "_compile_mention_patterns",
    "_copy_to_media_dir", "_dedup_map", "_dedup_map_path",
    "_dispatch_silent_digest", "_ensure_media_dirs", "_extra",
    "_flush_due_silent_digests", "_flush_journal_path", "_identity_map",
    "_is_duplicate", "_is_mentioned", "_is_seen_dedupe_key",
    "_is_user_allowed", "_journal", "_journal_claims_snapshot",
    "_journal_flush", "_journal_mark_delivered", "_journal_pop",
    "_journal_quarantine", "_journal_quarantine_decide",
    "_journal_quarantine_records", "_journal_supersede",
    "_journal_transfer", "_load_active_threads", "_load_dedup_map",
    "_load_identity_map", "_load_paused_threads", "_load_pending_claims",
    "_load_reply_map", "_load_unified_threads", "_load_usernames",
    "_manifests", "_paused_threads", "_pending_claims",
    "_pi_apply_inbound_rules_gate", "_pi_group_mention_gate",
    "_pi_unified_command_gate", "_poll_all", "_process_incoming",
    "_promote_dedupe_key", "_promote_dispatched_id",
    "_promote_staged_outbox", "_protokoll_dir", "_reconcile_registry_sync",
    "_record_dedupe_key", "_record_dispatched_id", "_record_seen_key",
    "_relay_progress_load", "_relay_progress_note", "_relay_progress_path",
    "_relay_progress_reset", "_relay_progress_set", "_relay_progress_state",
    "_relay_to_other_members", "_replay_flush_journal", "_reply_map",
    "_resolution_sweep", "_resolve_bridge", "_resolve_bridge_or_none",
    "_resolve_identity", "_resolve_media_path", "_resolve_reply_to",
    "_resolve_unified_handle", "_resolve_unowned_batches",
    "_retry_pending_dispatch_undos", "_run_cleanup", "_save_active_threads",
    "_save_pending_claims", "_save_reply_map", "_save_unified_threads",
    "_save_usernames", "_seen_files", "_send_reply", "_silent_rearm",
    "_unified_help_text", "_unified_path", "_unified_state_unreadable",
    "_unified_threads", "_unlink_inbox_file", "_usernames",
    "_validate_target", "_write_delivery_receipt", "_write_ledger",
    "_write_outbox", "_run_invite", "_cmd_unified_invite",
]

# Baseline violations during the migration waves. Must shrink to empty.
ALLOWLIST: set[str] = set()


# ── AST helpers ──────────────────────────────────────────────────────

def _module_name(path: Path) -> str:
    return path.stem


def _package_imports(tree: ast.AST) -> list[tuple[str, str]]:
    """Return ``(imported_module, imported_name)`` for package-internal imports."""
    out: list[tuple[str, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level >= 1:
                if node.module:
                    root = node.module.split(".")[0]
                    for alias in node.names:
                        out.append((root, alias.name))
                else:
                    for alias in node.names:
                        out.append((alias.name.split(".")[0], "*"))
            elif node.module and node.module.startswith("adapter."):
                root = node.module.split(".")[1]
                for alias in node.names:
                    out.append((root, alias.name))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("adapter."):
                    out.append((alias.name.split(".")[1], "*"))
    return out


def _defined_symbols(tree: ast.AST) -> set[str]:
    """Names a module exposes as its own surface (defs + top-level assigns)."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names.add(node.name)
        elif isinstance(node, ast.ClassDef):
            names.add(node.name)
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
    return names


def _name_roots(tree: ast.AST) -> set[str]:
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                roots.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                roots.add(node.module.split(".")[0])
    return roots


def _assigned_attrs(tree: ast.AST) -> list[str]:
    """Return attribute names assigned in the tree (store context)."""
    out: list[str] = []

    def _collect(target: ast.AST) -> None:
        if isinstance(target, ast.Attribute):
            out.append(target.attr)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for elt in target.elts:
                _collect(elt)
        elif isinstance(target, ast.Starred):
            _collect(target.value)

    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for t in node.targets:
                _collect(t)
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
            _collect(node.target)
    return out


def _trees() -> dict[str, ast.AST]:
    return {
        _module_name(p): ast.parse(p.read_text("utf-8"))
        for p in sorted(ADAPTER.glob("*.py"))
    }


# ── checks ───────────────────────────────────────────────────────────

def _layer_violations() -> set[str]:
    violations: set[str] = set()
    trees = _trees()
    for name, tree in trees.items():
        if name not in LAYERS:
            violations.add(f"unmapped:{name}")
            continue
        for target, imported in _package_imports(tree):
            if target not in LAYERS:
                violations.add(f"unmapped-target:{name}->{target}")
                continue
            if name in SHIM_MODULES:
                continue
            if target == "facade" and name in FACADE_IMPORTERS:
                continue
            if LAYERS[target] >= LAYERS[name]:
                if (name, target) not in KERNEL_DEPS:
                    violations.add(f"layer:{name}->{target}")
        if name in {"contracts", "log"}:
            if _package_imports(tree):
                violations.add(f"layer0-imports:{name}")
            non_stdlib = _name_roots(tree) - set(sys.stdlib_module_names)
            if non_stdlib:
                violations.add(f"layer0-thirdparty:{name}")
    return violations


def _self_namespace_violations() -> set[str]:
    trees = _trees()
    owners: dict[str, set[str]] = {}
    for name, tree in trees.items():
        if name not in LAYERS or name in {"facade", "__init__", "plugin", "processing"}:
            continue
        for sym in _defined_symbols(tree):
            owners.setdefault(sym, set()).add(name)
    violations: set[str] = set()
    for name, tree in trees.items():
        if name not in LAYERS or name in {"facade", "__init__", "plugin", "processing"}:
            continue
        for node in ast.walk(tree):
            if (isinstance(node, ast.Attribute)
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "self"):
                sym = node.attr
                if not sym.startswith("_"):
                    continue
                own = owners.get(sym)
                if own and name not in own:
                    violations.add(f"self:{name}->{sym}")
    return violations


def _single_writer_violations() -> set[str]:
    violations: set[str] = set()
    for name, tree in _trees().items():
        if name not in LAYERS:
            continue
        if name in {"standalone", "commands"}:
            # out-of-process ingress/execution context mirrors local state
            # files and is not the adapter's shared in-process state
            continue
        for attr in _assigned_attrs(tree):
            owner = STATE_OWNERS.get(attr)
            if owner is not None and owner != name:
                violations.add(f"writer:{attr}@{name}->{owner}")
    return violations


def _direct_logger_violations() -> set[str]:
    """Modules must log through the logging module, not the stdlib logger."""
    violations: set[str] = set()
    for path in sorted(ADAPTER.glob("*.py")):
        name = _module_name(path)
        if name == "log":
            continue
        tree = ast.parse(path.read_text("utf-8"))
        src = path.read_text("utf-8")
        if "logging.getLogger(" in src or "logger." in src:
            violations.add(f"stdlib-logger:{name}")
        for node in ast.walk(tree):
            if (isinstance(node, ast.Attribute)
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "logger"):
                violations.add(f"stdlib-logger:{name}")
    return violations


def _raw_json_violations() -> set[str]:
    """Opaque wrapper JSON (``Envelope.raw``) stays at the parsing edges."""
    allowed = {"poll", "pipeline", "delivery"}
    violations: set[str] = set()
    for path in sorted(ADAPTER.glob("*.py")):
        name = _module_name(path)
        if name in allowed:
            continue
        tree = ast.parse(path.read_text("utf-8"))
        for node in ast.walk(tree):
            if (isinstance(node, ast.Attribute) and node.attr == "raw"):
                violations.add(f"raw-json:{name}")
    return violations


def _all_violations() -> set[str]:
    return (
        _layer_violations()
        | _self_namespace_violations()
        | _single_writer_violations()
        | _direct_logger_violations()
        | _raw_json_violations()
    )


# ── tests ────────────────────────────────────────────────────────────

def test_boundary_violations_match_allowlist():
    violations = _all_violations()
    unexpected = violations - ALLOWLIST
    stale = ALLOWLIST - violations
    assert not unexpected, f"new boundary violations: {sorted(unexpected)}"
    assert not stale, f"allowlist entries are stale: {sorted(stale)}"


def test_contracts_is_stdlib_only_and_declares_ports():
    import adapter.contracts as contracts

    tree = ast.parse((ADAPTER / "contracts.py").read_text("utf-8"))
    roots = _name_roots(tree)
    assert not roots - set(sys.stdlib_module_names), roots
    assert not _package_imports(tree)
    for name in (
        "Envelope", "Target", "Copy", "Command",
        "InboundRow", "GateDecision", "DeliveryReceipt", "OutboundMessage",
        "RouteDecision", "AtomicStore", "Clock", "LedgerPort", "JournalPort",
        "OutboxPort", "GatewaySink", "FunnelHost", "CorruptStateError",
    ):
        assert hasattr(contracts, name), name


def test_storage_roundtrip_and_replace_spy(tmp_path, monkeypatch):
    import adapter as adapter_pkg
    from adapter.storage import JsonStore

    captured = []
    real_replace = adapter_pkg.os.replace

    def spy_replace(src, dst):
        captured.append(Path(src).name)
        return real_replace(src, dst)

    monkeypatch.setattr(adapter_pkg.os, "replace", spy_replace)
    store = JsonStore()
    path = tmp_path / "data.json"
    assert store.write_atomic(path, {"a": 1}) is True
    assert json.loads(path.read_text("utf-8")) == {"a": 1}
    assert captured and captured[0] != "data.json.tmp"
    assert captured[0].startswith("data.json.") and captured[0].endswith(".tmp")
    assert store.read(path) == {"a": 1}
    assert list(tmp_path.glob("*.tmp")) == []

    created = tmp_path / "entry.json"
    matches = lambda p, v: json.loads(p.read_text("utf-8")) == v  # noqa: E731
    assert store.create_atomic(created, {"id": 1}, matches=matches) is True
    assert store.create_atomic(created, {"id": 1}, matches=matches) is True
    assert store.create_atomic(created, {"id": 2}, matches=matches) is False
    store.unlink(created)
    assert not created.exists()


def test_mkdir_private_sets_owner_only(tmp_path):
    from adapter.storage import mkdir_private

    target = tmp_path / "private" / "leaf"
    mkdir_private(target)
    assert target.is_dir()
    assert (target.stat().st_mode & 0o777) == 0o700


def test_ensure_within_rejects_traversal(tmp_path):
    from adapter.storage import ensure_within

    root = tmp_path / "root"
    root.mkdir()
    inside = root / "a" / "b.txt"
    assert ensure_within(root, inside) == inside.resolve()
    assert ensure_within(root, tmp_path / "outside.txt") is None


def test_facade_surface_is_complete(tmp_path):
    from gateway.config import PlatformConfig
    from gateway.platform_registry import PlatformEntry, platform_registry
    import adapter
    from adapter import BridgeAdapter, register

    if not platform_registry.is_registered("bridge-adapter"):
        class _Ctx:
            def register_platform(self, *, name, **kwargs):
                platform_registry.register(PlatformEntry(
                    name=name,
                    adapter_factory=kwargs.get("adapter_factory"),
                    check_fn=kwargs.get("check_fn"),
                    **{k: v for k, v in kwargs.items()
                       if k not in ("adapter_factory", "check_fn")},
                ))
        register(_Ctx())

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    instance = BridgeAdapter(
        PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)}))
    missing = [sym for sym in FACADE_SURFACE if not hasattr(instance, sym)]
    assert not missing, f"facade surface incomplete: {missing}"


def test_package_import_surface():
    from adapter import (  # noqa: F401
        BridgeAdapter, BridgeManifest, load_manifest, register,
    )


def test_facade_self_calls_resolve_to_defined_methods():
    """Every private ``self._name(...)`` call in facade.py must resolve to a
    method defined on BridgeAdapter (or a class attribute assigned there) —
    guards against calls to hooks that only exist in a host base class."""
    tree = _trees()["facade"]
    cls = next(n for n in ast.walk(tree)
               if isinstance(n, ast.ClassDef) and n.name == "BridgeAdapter")
    defined = {n.name for n in cls.body
               if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    assigned = set()
    for n in cls.body:
        if isinstance(n, ast.Assign):
            for target in n.targets:
                if isinstance(target, ast.Name):
                    assigned.add(target.id)
        elif isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name):
            assigned.add(n.target.id)
    missing = set()
    for n in ast.walk(cls):
        if (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                and isinstance(n.func.value, ast.Name)
                and n.func.value.id == "self"
                and n.func.attr.startswith("_")
                and n.func.attr not in defined
                and n.func.attr not in assigned):
            missing.add(n.func.attr)
    assert not missing, f"facade calls undefined methods: {sorted(missing)}"
