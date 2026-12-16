"""Tests for the registry-based bridge adapter.

These tests cover the manifest loader, registry scanning, target
validation, and the runtime reconcile logic. They run against the
``adapter`` module directly; the Hermes gateway SDK imports are
available because the plugin is loaded from a Hermes installation.
"""
import asyncio
import json
import os
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

# Make the repo root importable so ``import adapter`` works regardless of
# how pytest is invoked.
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import adapter  # noqa: E402
from adapter import (
    BridgeAdapter,
    BridgeConfig,
    BridgeManifest,
    load_manifest,
    read_manifest,
    scan_registry,
)


# ── Fixtures ────────────────────────────────────────────────────────


@pytest.fixture(autouse=True)
def _register_platform():
    """Register ``bridge-adapter`` in the platform_registry so that
    ``Platform("bridge-adapter")`` resolves (the enum's ``_missing_`` only
    creates a pseudo-member for runtime-registered plugins)."""
    from gateway.platform_registry import platform_registry

    from adapter import register

    class _Ctx:
        def __init__(self):
            self.names = []

        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(name=name, adapter_factory=kwargs.get("adapter_factory"),
                                  check_fn=kwargs.get("check_fn"), **{
                                      k: v for k, v in kwargs.items()
                                      if k not in ("adapter_factory", "check_fn")})
            platform_registry.register(entry)
            self.names.append(name)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())

    yield
    # Leave registry as found; Hermes manages it at runtime.


# ── Manifest loader ─────────────────────────────────────────────────


def test_load_manifest_valid():
    manifest = {
        "name": "imsg",
        "service": "imessage",
        "host": "mac-mini-01",
        "target_format": ["email", "phone", "chat_id"],
        "capabilities": ["text"],
    }
    m = load_manifest(manifest)
    assert m.name == "imsg"
    assert m.service == "imessage"
    assert m.host == "mac-mini-01"
    assert m.target_format == ["email", "phone", "chat_id"]
    assert m.capabilities == ["text"]


def test_load_manifest_defaults():
    m = load_manifest({"name": "telegram"})
    assert m.name == "telegram"
    assert m.service == "telegram"  # defaults to name
    assert m.host == ""
    assert m.target_format == []
    assert m.capabilities == []


def test_load_manifest_invalid_missing_name():
    with pytest.raises(ValueError):
        load_manifest({"service": "imessage"})


def test_load_manifest_invalid_empty_name():
    with pytest.raises(ValueError):
        load_manifest({"name": "", "service": "imessage"})


def test_load_manifest_invalid_name_traversal():
    """The name becomes a filesystem component — traversal is rejected."""
    with pytest.raises(ValueError, match=r"path separator or traversal"):
        load_manifest({"name": "../../backup"})


def test_load_manifest_invalid_name_path_separators():
    """Single- and double-slash / backslash names are rejected too."""
    for bad in ("sub/bridge", "bridge/../evil", "a\\b", "x//y"):
        with pytest.raises(ValueError, match=r"^Manifest name contains path"):
            load_manifest({"name": bad})


def test_load_manifest_valid_name_unaffected():
    """Pin: plain identifiers (the deployed names) keep working."""
    for good in ("imsg", "telegram", "bridge~t-123", "imsg-2.5.0"):
        m = load_manifest({"name": good})
        assert m.name == good


def test_load_manifest_invalid_not_mapping():
    with pytest.raises(ValueError):
        load_manifest(["not", "a", "mapping"])  # type: ignore[arg-type]


def test_load_manifest_scalar_target_format_becomes_list():
    m = load_manifest({"name": "x", "target_format": "email"})
    assert m.target_format == ["email"]


def test_read_manifest_roundtrip(tmp_path):
    p = tmp_path / "imsg.yaml"
    p.write_text(
        "name: imsg\n"
        "service: imessage\n"
        "host: mac-mini-01\n"
        "target_format: [email, phone, chat_id]\n"
        "capabilities: [text]\n",
        encoding="utf-8",
    )
    m = read_manifest(p)
    assert m.name == "imsg"
    assert m.service == "imessage"
    assert m.target_format == ["email", "phone", "chat_id"]


def test_read_manifest_empty_file(tmp_path):
    p = tmp_path / "empty.yaml"
    p.write_text("", encoding="utf-8")
    with pytest.raises(ValueError):
        read_manifest(p)


# ── accepts_target ──────────────────────────────────────────────────


def test_accepts_target_no_constraint_accepts_anything():
    m = BridgeManifest(name="x")  # no target_format
    assert m.accepts_target("alex@example.com")
    assert m.accepts_target("alice")
    assert m.accepts_target("+15551234567")


def test_accepts_target_empty_rejected():
    m = BridgeManifest(name="x")
    assert not m.accepts_target("")


def test_accepts_target_email_ok():
    m = BridgeManifest(name="imsg", target_format=["email"])
    assert m.accepts_target("alex@example.com")


def test_accepts_target_email_wrong():
    m = BridgeManifest(name="imsg", target_format=["email"])
    assert not m.accepts_target("alice")  # no @, no digit → not routable


def test_accepts_target_phone_ok():
    m = BridgeManifest(name="sms", target_format=["phone"])
    assert m.accepts_target("+15551234567")


def test_accepts_target_phone_wrong():
    m = BridgeManifest(name="sms", target_format=["phone"])
    assert not m.accepts_target("alice")  # no digit


def test_accepts_target_chat_id_ok():
    m = BridgeManifest(name="matrix", target_format=["chat_id"])
    assert m.accepts_target("!room:matrix.org")


def test_accepts_target_multiple_formats():
    m = BridgeManifest(name="imsg", target_format=["email", "phone", "chat_id"])
    assert m.accepts_target("alex@example.com")
    assert m.accepts_target("+15551234567")
    assert m.accepts_target("alice")  # chat_id accepts anything non-empty


# ── scan_registry ────────────────────────────────────────────────────


def test_scan_registry_finds_new_bridge(tmp_path):
    reg = tmp_path / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\nservice: imessage\ntarget_format: [email, phone, chat_id]\n",
        encoding="utf-8",
    )
    found = scan_registry(reg)
    assert "imsg" in found
    assert isinstance(found["imsg"], BridgeManifest)
    assert found["imsg"].service == "imessage"
    assert found["imsg"].target_format == ["email", "phone", "chat_id"]


def test_scan_registry_missing_dir(tmp_path):
    reg = tmp_path / "does-not-exist"
    assert scan_registry(reg) == {}


def test_scan_registry_ignores_non_yaml(tmp_path):
    reg = tmp_path / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    (reg / "notes.txt").write_text("name: not-a-bridge\n", encoding="utf-8")
    found = scan_registry(reg)
    assert set(found) == {"imsg"}


def test_scan_registry_skips_bad_manifest(tmp_path, caplog):
    reg = tmp_path / "registry"
    reg.mkdir()
    (reg / "good.yaml").write_text("name: good\n", encoding="utf-8")
    (reg / "bad.yaml").write_text("service: no-name\n", encoding="utf-8")  # missing name
    found = scan_registry(reg)
    assert set(found) == {"good"}


def test_scan_registry_removed(tmp_path):
    reg = tmp_path / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    assert set(scan_registry(reg)) == {"imsg"}
    (reg / "imsg.yaml").unlink()
    assert scan_registry(reg) == {}


def test_scan_registry_name_from_manifest_not_filename(tmp_path):
    reg = tmp_path / "registry"
    reg.mkdir()
    (reg / "file-a.yaml").write_text("name: real-a\n", encoding="utf-8")
    found = scan_registry(reg)
    assert "real-a" in found
    assert "file-a" not in found


def test_scan_registry_skips_traversal_name_manifest(tmp_path):
    """A traversal name never even reaches the reconcile registration."""
    reg = tmp_path / "registry"
    reg.mkdir()
    (reg / "good.yaml").write_text("name: good\n", encoding="utf-8")
    (reg / "evil.yaml").write_text("name: ../../backup\n", encoding="utf-8")
    found = scan_registry(reg)
    assert set(found) == {"good"}


# ── reconcile_registry via BridgeAdapter ─────────────────────────────


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    """Build a BridgeAdapter wired to a temporary bridge_dir."""
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    cfg = PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"},
    )
    return BridgeAdapter(cfg)


def test_reconcile_registers_new_bridge(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\nservice: imessage\ntarget_format: [email]\n",
        encoding="utf-8",
    )
    a._reconcile_registry_sync()
    assert "imsg" in a._bridges
    assert "imsg" in a._manifests
    assert a._manifests["imsg"].service == "imessage"
    # Folders created
    assert (a._bridge_dir / "inbox" / "imsg").is_dir()
    assert (a._bridge_dir / "outbox" / "imsg").is_dir()
    assert (a._bridge_dir / "status" / "imsg").is_dir()
    assert (a._bridge_dir / "media" / "imsg" / "incoming").is_dir()
    assert (a._bridge_dir / "media" / "imsg" / "outgoing").is_dir()


def test_reconcile_unregisters_removed_bridge(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    assert "imsg" in a._bridges
    # Simulate rm of the manifest
    (reg / "imsg.yaml").unlink()
    a._reconcile_registry_sync()
    assert "imsg" not in a._bridges
    assert "imsg" not in a._manifests
    # status + media cleaned up
    assert not (a._bridge_dir / "status" / "imsg").exists()
    assert not (a._bridge_dir / "media" / "imsg").exists()


def test_reconcile_idempotent(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    before = list(a._bridges)
    a._reconcile_registry_sync()
    a._reconcile_registry_sync()
    assert a._bridges == before


def test_reconcile_no_registry_dir_is_noop(tmp_path):
    a = _make_adapter(tmp_path)
    a._reconcile_registry_sync()  # registry/ does not exist yet
    assert a._bridges == []


def test_reconcile_traversal_name_stays_unregistered(tmp_path):
    """End-to-end: an invalid name registers nowhere and mkdirs nothing.

    Without the name validation, ``_register_bridge("../../backup", …)``
    would mkdir ``bridge/inbox/../../backup`` → ``<tmp>/backup`` (and
    ``_unregister_bridge`` would ``shutil.rmtree`` that same escaped dir).
    """
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "evil.yaml").write_text("name: ../../backup\n", encoding="utf-8")
    a._reconcile_registry_sync()
    assert a._bridges == []
    assert a._manifests == {}
    # Neither the escaped target nor an in-tree shadow exists.
    assert not (a._bridge_dir / ".." / "backup").exists()
    assert not (a._bridge_dir / "backup").exists()
    # A later valid manifest still registers normally (no poisoned state).
    (reg / "evil.yaml").unlink()
    (reg / "good.yaml").write_text("name: good\n", encoding="utf-8")
    a._reconcile_registry_sync()
    assert "good" in a._bridges
    assert (a._bridge_dir / "inbox" / "good").is_dir()


def test_poll_all_picks_up_newly_registered_bridge(tmp_path):
    """A bridge added to the registry is polled on the next cycle."""
    a = _make_adapter(tmp_path)
    # The row is consumed only after a POSITIVE handoff (§9.2), so the
    # gateway under test installs a handler: without one the gateway
    # declines the event and the row is deliberately kept (see the
    # no-handler tests).
    a.handle_message = AsyncMock()
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "a.yaml").write_text("name: a\n", encoding="utf-8")
    a._reconcile_registry_sync()
    # Drop a message into inbox/a/ and ensure _poll_all processes it.
    inbox_a = a._bridge_dir / "inbox" / "a"
    inbox_a.mkdir(parents=True, exist_ok=True)
    (inbox_a / "msg.json").write_text(
        '{"sender":"u1","text":"hi","chat":{"id":"c1","type":"direct"}}',
        encoding="utf-8",
    )
    asyncio.run(a._poll_all())
    assert not (inbox_a / "msg.json").exists()  # processed → unlinked


def test_poll_all_transient_error_survives_and_reprocesses(tmp_path):
    """One transient handle_message failure must not tombstone the file.

    Regression for the P1: the seen-mark was added *before* the
    _process_incoming call without a guard, so any exception silently
    killed the file until an adapter restart. Now the entry is discarded
    and the very next poll retries it.
    """
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()

    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    # No wrapper-id in the payload → no dedupe pre-stamp, so the retry
    # reaches a real re-dispatch (the wrapper_id_drops_duplicate pin below
    # covers the documented id-tracked path).
    (inbox / "msg.json").write_text(
        '{"sender":"u1","text":"hi","chat":{"id":"c1","type":"direct"}}',
        encoding="utf-8",
    )
    key = str((inbox / "msg.json").absolute())

    class _Transient(Exception):
        pass

    failing = AsyncMock(side_effect=_Transient("backend hiccup"))
    a.handle_message = failing
    asyncio.run(a._poll_all())  # must NOT raise (loop survives)

    assert failing.await_count == 1  # the turn was attempted
    assert key not in a._seen_files  # seen-entry discarded on failure
    assert (inbox / "msg.json").exists()  # file stays for retry

    # Next poll with a healthy handler: processed → unlinked.
    healthy = AsyncMock()
    a.handle_message = healthy
    asyncio.run(a._poll_all())
    assert healthy.await_count == 1  # re-processed
    assert not (inbox / "msg.json").exists()

    # And a healthy subsequent poll is a no-op (no re-dispatch storm).
    asyncio.run(a._poll_all())
    assert healthy.await_count == 1


def test_poll_all_retry_with_wrapper_id_redispatches(tmp_path):
    """Pin (revised, round-10): the wrapper-id pre-stamp is TWO-PHASE like
    the dedupe-key ledger — a FAILED turn releases the pending id so the
    retry reaches the handler (no-loss, at-least-once); a COMPLETED turn
    confirms the id so wrapper retries and crash re-polls still drop as
    duplicate. The old once-only loss tradeoff was accepted 2026-12-12 and
    deliberately revoked when the review proved the loss window."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()

    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    payload = ('{"id":"w1","sender":"u1","text":"hi",'
               '"chat":{"id":"c1","type":"direct"}}')
    (inbox / "msg.json").write_text(payload, encoding="utf-8")

    class _Transient(Exception):
        pass

    failing = AsyncMock(side_effect=_Transient("backend hiccup"))
    a.handle_message = failing
    asyncio.run(a._poll_all())            # turn fails
    assert failing.await_count == 1
    assert (inbox / "msg.json").exists()  # file survives for the retry

    healthy = AsyncMock()
    a.handle_message = healthy
    asyncio.run(a._poll_all())
    assert healthy.await_count == 1       # the retry REACHED the handler
    assert not (inbox / "msg.json").exists()

    # completed turn → id confirmed: a re-poll with the SAME id drops
    (inbox / "replay.json").write_text(payload, encoding="utf-8")
    asyncio.run(a._poll_all())
    assert healthy.await_count == 1
    assert not (inbox / "replay.json").exists()


def test_entry_flush_failure_re_arms_buffered_entries(tmp_path):
    """Flush-on-entry rides the current dispatch; when the turn THROWS the
    flushed (already rendered, persisted empty) entries must re-arm as a
    digesting window — old material retries instead of vanishing."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    a._is_user_allowed = lambda bridge, uid: True
    a._unified_threads["team"] = {
        "name": "team", "created_at": "2026-12-14T00:00:00+01:00",
        "created_by": "u1", "aliases": [], "mode": "participant",
        "members": {"imsg:tc": {"handle": "u1", "addresses": []}},
    }
    st = a._adaptive_state("team")
    st["state"] = "digesting"
    st["buffer"] = [{"ts": 1700000000.0, "sender": "u1", "text": "OLD"}]
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()

    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": "m77", "sender": "u1", "text": "new",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    row = inbox / "m77.json"
    row.write_text(json.dumps(data), encoding="utf-8")

    called = {"texts": []}
    class _Raiser:
        async def __call__(self, event):
            called["texts"].append(getattr(event, "text", ""))
            raise RuntimeError("gateway hiccup")
    a.handle_message = _Raiser()
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        pass
    # the OLD entry is re-armed on disk, not lost
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert back["buffer"], "re-armed buffer must be non-empty"
    assert any(e.get("text") == "OLD" for e in back["buffer"])
    assert back["state"] == "digesting"

def test_bridge_config_from_manifest():
    m = BridgeManifest(
        name="imsg", service="imessage", target_format=["email"], capabilities=["text"]
    )
    bc = BridgeConfig("imsg", {}, manifest=m)
    assert bc.name == "imsg"
    assert bc.manifest is m
    assert bc.service == "imessage"
    assert bc.target_format == ["email"]


def test_bridge_config_without_manifest_keeps_defaults():
    bc = BridgeConfig("imsg", {})
    assert bc.manifest is None
    assert bc.service is None  # not declared anywhere
    assert bc.target_format == []


def test_validate_target_with_manifest(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8"
    )
    a._reconcile_registry_sync()
    assert a._validate_target("imsg", "alex@example.com") is True
    assert a._validate_target("imsg", "alice") is False


def test_validate_target_unknown_bridge_is_permissive(tmp_path):
    a = _make_adapter(tmp_path)
    # No manifest for "telegram" → permissive
    assert a._validate_target("telegram", "anything") is True


def test_validate_target_no_manifest_is_permissive(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")  # no target_format
    a._reconcile_registry_sync()
    assert a._validate_target("imsg", "anything") is True


# ── connect() boots from registry, no inbox scan ─────────────────────


def test_connect_with_registry(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    ok = asyncio.run(a.connect())
    assert ok is True
    assert "imsg" in a._bridges
    asyncio.run(a.disconnect())


def test_connect_without_registry_starts_and_waits(tmp_path):
    a = _make_adapter(tmp_path)
    ok = asyncio.run(a.connect())
    # Registry design: zero bridges is not a failure — the adapter boots
    # and the registry loop waits for manifests to appear at runtime.
    assert ok is True
    assert a._bridges == []
    asyncio.run(a.disconnect())

# ── Routing context injection ────────────────────────────────


def test_process_incoming_injects_routing_context(tmp_path):
    from unittest.mock import AsyncMock

    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"  # allow the test sender
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()

    a.handle_message = AsyncMock()

    async def run():
        await a._process_incoming(
            "imsg",
            {
                "sender": "user@example.com",
                "text": "Hallo",
                "chat": {"id": "user@example.com", "type": "direct"},
                "reply_to": "abc123",
            },
            tmp_path / "x.json",
        )

    asyncio.run(run())

    a.handle_message.assert_awaited_once()
    event = a.handle_message.await_args[0][0]
    assert "[Message from user@example.com, bridge imsg," in event.text
    assert "reply to imsg~user@example.com" in event.text
    # The session chat_id must be the routable address so a session reply
    # routes back to the bridge (separator regression guard).
    assert event.source.chat_id == "imsg~user@example.com"
    assert "reply_to abc123" in event.text
    # original text preserved
    assert event.text.startswith("Hallo")


def test_group_chat_without_mention_deletes_file(tmp_path):
    """Mention-gated group message must delete the inbox file.

    Regression for the "needs a gateway restart" bug: a group message that
    fails mention gating was marked in _seen_files but never unlinked, so it
    stayed in the inbox AND in _seen_files → never processed again until a
    restart cleared _seen_files. The file must be removed on the spot.
    """
    from unittest.mock import AsyncMock

    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()

    inbox_file = tmp_path / "bridge" / "inbox" / "imsg" / "grp.json"
    inbox_file.parent.mkdir(parents=True, exist_ok=True)
    inbox_file.write_text("{}", encoding="utf-8")
    a._seen_files.add(str(inbox_file.absolute()))

    async def run():
        await a._process_incoming(
            "imsg",
            {
                "sender": "someone@example.com",
                "text": "just chatting among ourselves",
                "chat": {"id": "grp", "type": "group"},
            },
            inbox_file,
        )

    asyncio.run(run())

    a.handle_message.assert_not_awaited()
    assert not inbox_file.exists(), "mention-gated file should be deleted"


# ── Bridge-target separator `~` ────────────────────────────────


def test_resolve_bridge_tilde_separator(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    (reg / "talk.yaml").write_text("name: talk\n", encoding="utf-8")
    a._reconcile_registry_sync()
    assert a._resolve_bridge("imsg~user@example.com") == "imsg"
    assert a._resolve_bridge("talk~room1") == "talk"


def test_resolve_bridge_or_none_tilde(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    assert a._resolve_bridge_or_none("imsg~user@example.com") == "imsg"
    assert a._resolve_bridge_or_none("talk~room1") is None  # talk not registered


def test_send_tilde_separator_writes_outbox(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    res = asyncio.run(a.send("imsg~user@example.com", "Hallo"))
    assert res.success is True
    assert (a._bridge_dir / "outbox" / "imsg").exists()


def test_send_tilde_separator_strips_prefix_for_validation(tmp_path):
    """Target validation must run on the bare target (after ``~``), not on
    the full ``<bridge>~<target>`` string — otherwise the bridge prefix
    could mask an invalid target. Here ``sms2`` (phone-only) with target
    ``alice`` (no digits) must fail routing: with the old ``:`` split the
    whole ``sms2~alice`` was validated and the ``2`` in the prefix satisfied
    the ``phone`` digit check, misrouting a non-phone target."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "sms2.yaml").write_text("name: sms2\ntarget_format: [phone]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    res = asyncio.run(a.send("sms2~alice", "Hallo"))
    assert res.success is False
    assert res.error_kind == "routing"
    assert "alice" in res.error


# ── Routing fallback — unroutable target → SendResult error ──


def test_send_routable_writes_outbox(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()

    res = asyncio.run(a.send("imsg~user@example.com", "Hallo"))
    assert res.success is True
    assert (a._bridge_dir / "outbox" / "imsg").exists()


def test_send_unknown_bridge_fails_with_routing_error(tmp_path):
    a = _make_adapter(tmp_path)
    # No manifest for "talk" → not registered → unroutable
    res = asyncio.run(a.send("talk~some-chat", "Hallo"))
    assert res.success is False
    assert "talk" in res.error
    assert "bridge" in res.error.lower()
    # No outbox written for an unknown bridge
    assert not (a._bridge_dir / "outbox" / "talk").exists()


def test_send_wrong_target_format_fails_with_routing_error(tmp_path):
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()

    # imsg accepts email only; a bare name is not a valid target
    res = asyncio.run(a.send("imsg~alice", "Hallo"))
    assert res.success is False
    assert "target" in res.error.lower()
    assert "imsg" in res.error


def test_send_without_any_bridges_fails(tmp_path):
    a = _make_adapter(tmp_path)
    res = asyncio.run(a.send("anything", "Hallo"))
    assert res.success is False


# ── standalone_sender_fn (out-of-process cron delivery) ──────


def _make_pconfig(bridge_dir: Path):
    """Build a PlatformConfig with bridge_dir in extra (like env_enablement_fn)."""
    from gateway.config import PlatformConfig
    return PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})


def test_standalone_send_writes_outbox(tmp_path):
    from adapter import _standalone_send
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    pconfig = _make_pconfig(bridge_dir)

    res = asyncio.run(_standalone_send(pconfig, "imsg~user@example.com", "Hallo cron"))
    assert res.get("success") is True
    outbox = bridge_dir / "outbox" / "imsg"
    files = list(outbox.glob("*.json"))
    assert len(files) == 1
    data = json.loads(files[0].read_text("utf-8"))
    assert data["bridge"] == "imsg"
    assert data["target"] == "user@example.com"
    assert data["text"] == "Hallo cron"


def test_standalone_send_wrong_target_format_fails(tmp_path):
    from adapter import _standalone_send
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    pconfig = _make_pconfig(bridge_dir)

    res = asyncio.run(_standalone_send(pconfig, "imsg~alice", "Hallo"))
    assert res.get("success") is not True
    assert "target" in res.get("error", "").lower()
    # No outbox written for an invalid target
    assert not (bridge_dir / "outbox" / "imsg").exists()


def test_standalone_send_no_bridge_dir_fails(tmp_path):
    from adapter import _standalone_send
    # No bridge_dir in extra and no BRIDGE_DIR env → _resolve_bridge_dir returns None
    from gateway.config import PlatformConfig
    pconfig = PlatformConfig(enabled=True, extra={})
    res = asyncio.run(_standalone_send(pconfig, "imsg~user@example.com", "Hallo"))
    assert res.get("success") is not True
    assert "BRIDGE_DIR" in res.get("error", "")


def test_standalone_send_empty_chat_id_fails(tmp_path):
    from adapter import _standalone_send
    pconfig = _make_pconfig(tmp_path / "bridge")
    res = asyncio.run(_standalone_send(pconfig, "", "Hallo"))
    assert res.get("success") is not True
    assert "empty" in res.get("error", "").lower()


def test_standalone_send_traversal_bridge_name_fails(tmp_path):
    """The bridge half of a traversal chat_id is validated with the
    manifest-name family — the send fails with a clean error and no
    path outside the bridge dir is touched (registry lookup or outbox
    mkdir both resolve through the unvalidated name before the fix)."""
    from adapter import _standalone_send
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    pconfig = _make_pconfig(bridge_dir)

    for chat_id in (
        "../evil~user@example.com",   # traversal → outbox/<bridge> escape
        "../../evil~a@b",             # deeper traversal
        "..@evil~a@b",                # '..' without separators
        r"..\\..\\evil~a@b",          # backslash separators
        "../outside",                 # bare chat_id — bridge = whole string
    ):
        res = asyncio.run(_standalone_send(pconfig, chat_id, "Hallo"))
        assert res.get("success") is not True, chat_id
        assert "bridge standalone send" in res.get("error", ""), chat_id

    # Target-side traversal behind a valid bridge prefix is caught by the
    # bridge's declared target_format (pre-existing path) — also no write.
    res = asyncio.run(_standalone_send(pconfig, "imsg~../../etc", "Hallo"))
    assert res.get("success") is not True
    assert "target" in res.get("error", "").lower()

    # No outbox dir was created (positive sends would create outbox/,
    # traversal sends would have escaped: bridge_dir/outbox/../evil).
    assert list(bridge_dir.iterdir()) == [reg]
    assert not (tmp_path / "evil").exists()
    assert not (tmp_path / "outside").exists()


# ── Security: media path traversal ───────────────────


def test_resolve_media_path_rejects_traversal(tmp_path):
    """A crafted relative path with ../ escaping bridge_dir is rejected."""
    a = _make_adapter(tmp_path)
    # Create a sensitive file OUTSIDE the bridge dir.
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    # ../ from bridge_dir/... points at tmp_path/secret.txt
    result = a._resolve_media_path("../secret.txt")
    assert result is None


def test_resolve_media_path_rejects_absolute_outside(tmp_path):
    """An absolute path pointing outside bridge_dir is rejected."""
    a = _make_adapter(tmp_path)
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    result = a._resolve_media_path(str(secret))
    assert result is None


def test_resolve_media_path_accepts_inside(tmp_path):
    """A path inside bridge_dir resolves normally."""
    a = _make_adapter(tmp_path)
    media = a._bridge_dir / "media" / "imsg" / "incoming"
    media.mkdir(parents=True)
    f = media / "pic.jpg"
    f.write_text("img", encoding="utf-8")
    result = a._resolve_media_path("media/imsg/incoming/pic.jpg")
    assert result is not None
    assert result == f.resolve()


def test_copy_to_media_dir_rejects_traversal(tmp_path):
    """_copy_to_media_dir refuses to copy a source outside bridge_dir."""
    a = _make_adapter(tmp_path)
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    rel = a._copy_to_media_dir("imsg", str(secret), "abc123", "outgoing")
    assert rel is None


def test_copy_to_media_dir_accepts_inside(tmp_path):
    """_copy_to_media_dir copies a source inside bridge_dir."""
    a = _make_adapter(tmp_path)
    src = a._bridge_dir / "media" / "imsg" / "incoming"
    src.mkdir(parents=True)
    f = src / "doc.pdf"
    f.write_text("pdf", encoding="utf-8")
    rel = a._copy_to_media_dir("imsg", "media/imsg/incoming/doc.pdf", "abc123", "outgoing")
    assert rel is not None
    assert (a._bridge_dir / rel).exists()


# ── Host field must accept URLs (registry regression) ────


def test_manifest_host_accepts_url():
    """Host-exemption evidence: `host: https://cloud.example.com` contains `/` — the
    former separator check rejected it, so scan_registry skipped the whole
    talk.yaml manifest and the Talk bridge was never registered. host is a
    network endpoint, never used in path construction."""
    m = adapter.load_manifest(
        {"name": "talk", "service": "nextcloud-talk", "host": "https://cloud.example.com"}
    )
    assert m.host == "https://cloud.example.com"


def test_manifest_host_still_rejects_traversal():
    """The host exemption must not reopen a traversal hole."""
    with pytest.raises(ValueError):
        adapter.load_manifest({"name": "evil", "host": "../.."})
    with pytest.raises(ValueError):
        adapter.load_manifest({"name": "talk", "host": "https://x/../../etc"})


def test_manifest_service_separator_check_unchanged():
    """Contract stays: service/name-like fields still reject separators."""
    with pytest.raises(ValueError):
        adapter.load_manifest({"name": "talk", "service": "a/b"})


def test_load_manifest_invalid_dot_name():
    """A bridge name of ``.`` would make ``status/<name>``/``media/<name>``
    resolve onto the shared roots — and an unregister would rmtree them
    (every bridge's data with it). The manifest gate rejects it."""
    with pytest.raises(ValueError):
        load_manifest({"name": ".", "service": "x"})


def test_reconcile_refreshes_edited_manifest(tmp_path):
    """Editing a registered bridge's manifest (restart-free updates are
    the documented contract — e.g. inbound_rules or agent_instructions)
    takes effect on the next reconcile without any unregister or
    directory churn."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\nservice: imessage\ntarget_format: [email]\n",
        encoding="utf-8",
    )
    a._reconcile_registry_sync()
    assert "imsg" in a._bridges
    assert a._manifests["imsg"].agent_instructions == []
    tree_before = sorted(str(p) for p in a._bridge_dir.rglob("*") if p.is_dir())
    (reg / "imsg.yaml").write_text(
        "name: imsg\nservice: imessage\ntarget_format: [email]\n"
        "agent_instructions:\n  - keep answers short\n",
        encoding="utf-8",
    )
    a._reconcile_registry_sync()
    assert a._manifests["imsg"].agent_instructions == ["keep answers short"]
    assert a._bridge_configs["imsg"].manifest.agent_instructions == ["keep answers short"]
    tree_after = sorted(str(p) for p in a._bridge_dir.rglob("*") if p.is_dir())
    assert tree_after == tree_before


def test_reconcile_survives_bridge_without_cached_manifest(tmp_path):
    """A bridge whose entries were seeded outside the reconcile (no
    manifest cache) must not crash the registry scan on manifest edit."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\nservice: imessage\ntarget_format: [email]\n",
        encoding="utf-8",
    )
    a._bridges.append("imsg")  # externally seeded, manifest cache empty
    a._reconcile_registry_sync()
    assert a._manifests["imsg"].service == "imessage"


def test_poll_all_retry_with_dedupe_key_redispatches_after_failure(tmp_path):
    """A dedupe_key-carrying message whose turn threw is retried on the
    next poll instead of being dropped as ``dedupe_key_seen`` (two-phase
    ledger: the pre-stamp only persists as pending, the confirm happens
    when the pipeline completed without exception). Within a run the
    once-only semantics still hold — a completed message's key promotes
    to confirmed and later copies suppress."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()

    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    payload = ('{"sender":"u1","text":"hi",'
               '"chat":{"id":"c1","type":"direct"},'
               '"metadata":{"dedupe_key":"bdk1-test"}}')
    (inbox / "msg.json").write_text(payload, encoding="utf-8")

    class _Transient(Exception):
        pass

    failing = AsyncMock(side_effect=_Transient("backend hiccup"))
    a.handle_message = failing
    asyncio.run(a._poll_all())            # must NOT raise
    assert failing.await_count == 1
    assert (inbox / "msg.json").exists()  # file stays for retry

    healthy = AsyncMock()
    a.handle_message = healthy
    asyncio.run(a._poll_all())
    assert healthy.await_count == 1       # the retry REACHED the turn (two-phase)
    assert not (inbox / "msg.json").exists()

    # once-only within/after success: a later copy with the same key is
    # suppressed by the now-confirmed key
    (inbox / "dup.json").write_text(payload, encoding="utf-8")
    asyncio.run(a._poll_all())
    assert healthy.await_count == 1
    assert not (inbox / "dup.json").exists()
    receipt_lines = (a._bridge_dir / "delivery_receipts" / "imsg.jsonl").read_text("utf-8").splitlines()
    drops = [json.loads(l) for l in receipt_lines
             if json.loads(l).get("file") == "dup.json"]
    assert drops and drops[0]["drop_reason"] == "dedupe_key_seen"






# ── round 11: flush journal, silent re-arm, promote-on-buffered ─────────


def _seed_thread(a, mode="participant", old_text="OLD"):
    a.handle_message = AsyncMock()
    a._is_user_allowed = lambda bridge, uid: True
    a._unified_threads["team"] = {
        "name": "team", "created_at": "x", "created_by": "u1", "aliases": [],
        "mode": mode,
        "members": {"imsg:tc": {"handle": "u1", "addresses": []}},
    }
    st = a._adaptive_state("team")
    st["state"] = "digesting"
    if mode == "silent":
        st["buffer"] = [{"ts": 1700000000.0, "sender": "u1", "text": "OLD"}]
    else:
        st["buffer"] = [{"ts": 1700000000.0, "sender": "u1", "text": old_text}]
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    return st


def _row(a, mid):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": "u1", "text": "new",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


class _Raiser:
    def __init__(self, exc):
        self.exc = exc

    async def __call__(self, event):
        raise self.exc


def test_silent_flush_failure_re_arms_buffered_entries(tmp_path):
    """Silent flush-on-entry rides the current dispatch: a failed turn must
    re-arm the flushed (already consumed) entries like the timer path."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="silent")
    data, row = _row(a, "m99")
    a.handle_message = _Raiser(RuntimeError("gateway hiccup"))
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        pass
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert back["buffer"] and any(e.get("text") == "OLD" for e in back["buffer"])
    assert back["state"] == "digesting"


def test_flush_journal_restores_after_process_death(tmp_path):
    """A hard crash during the dispatch (no exception handler runs) leaves
    the durable flush journal behind — a restarted adapter replays it into
    the state instead of losing the confirmed entries. The CURRENT row is
    NOT journaled (its own retry re-delivers it)."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="participant")
    data, row = _row(a, "m100")
    a.handle_message = _Raiser(KeyboardInterrupt)   # hard process death proxy
    killer_caught = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except KeyboardInterrupt:
        killer_caught = True
    assert killer_caught
    jpath = a._bridge_dir / "unified_flush_journal.json"
    assert jpath.exists()                           # durable pending batch
    # fresh adapter = restart; the journal replays into the state
    from gateway.config import PlatformConfig
    from adapter import BridgeAdapter
    cfg2 = PlatformConfig(enabled=True, extra={"bridge_dir": str(tmp_path / "bridge")})
    b = BridgeAdapter(cfg2)
    b._load_unified_threads()   # the adapter loads on connect() in production
    fresh = b._unified_threads["team"]["_adaptive"]
    assert any(e.get("text") == "OLD" for e in fresh.get("buffer") or [])
    assert fresh["state"] == "digesting"
    assert not jpath.exists()                       # replay cleared it


def test_terminal_drop_after_flush_re_arms(tmp_path):
    """A deterministic gate that drops the ASSEMBLED bundle after the flush
    already consumed the buffer must re-arm the entries instead of losing
    them (receipt delivered_to_agent=False)."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="participant")
    data, row = _row(a, "m101")
    def _fake_gate(bridge, data_, filepath, text, chat_type):
        return {"delivered_to_agent": False, "drop_reason": "group_no_mention"}
    a._pi_group_mention_gate = _fake_gate
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec.get("drop_reason") == "group_no_mention"
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert back["buffer"] and any(e.get("text") == "OLD" for e in back["buffer"])
    assert not (a._bridge_dir / "unified_flush_journal.json").exists()


def test_silent_timer_cancellation_re_arms(tmp_path):
    """Cancellation during the silent timer dispatch keeps the batch:
    re-arm + persist BEFORE re-raising."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="silent")
    async def _cancel(name, bundle_text):
        raise asyncio.CancelledError()
    a._dispatch_silent_digest = _cancel
    try:
        asyncio.run(a._flush_due_silent_digests())
    except asyncio.CancelledError:
        pass
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert back["buffer"] and any(e.get("text") == "OLD" for e in back["buffer"])
    assert back["state"] == "digesting"


def test_silent_persist_failure_keeps_row_for_retry(tmp_path):
    """A failed persist must NOT dispatch the raw message either (silent
    semantics: the agent reads along, never replies) — raise so the poll
    loop un-sees and retries the row once the disk heals."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="silent")
    a._atomic_write_json = lambda *a, **k: False
    data, row = _row(a, "m102")
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    assert raised and row.exists()


def test_buffered_id_promotes_before_unlink(tmp_path):
    """A durably buffered row confirms its id IMMEDIATELY — a crash between
    the state save and the unlink makes the re-poll a duplicate drop, not
    a second buffered copy."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="silent")
    import time as _t
    st = a._adaptive_state("team")
    st["digest_until"] = _t.time() + 30.0   # NOT due → machine buffers
    a._save_unified_threads()
    data, row = _row(a, "m103")
    real_unlink = a._unlink_inbox_file
    a._unlink_inbox_file = lambda *_a, **_k: (_ for _ in ()).throw(OSError("boom"))
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except OSError:
        pass
    assert a._is_duplicate("imsg", data)            # crash re-poll → drop
    # sanity: the state buffered the entry EXACTLY once (a crash-window
    # duplicate would double it)
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    texts = [e.get("text") for e in back.get("buffer") or []]
    assert texts.count("new") == 1


def test_participant_rearm_survives_retry_without_dup(tmp_path):
    """After a failed flush + re-arm, the retried row re-adds only ITSELF:
    the buffer becomes [OLD, new] — never [OLD, new, new]."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="participant")
    data, row = _row(a, "m104")
    a.handle_message = _Raiser(RuntimeError("boom"))
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        pass
    # retry: same row, healthy handler — machine must not double-add
    a.handle_message = AsyncMock()
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert [e.get("text") for e in back.get("buffer") or []].count("new") == 1
    assert sum(1 for e in back["buffer"] if e.get("text") == "OLD") == 1


def test_protokoll_collect_persist_gate(tmp_path):
    """Protokoll collect: a failed persist must not ack; a completed
    collect CONFIRMS the id (crash re-poll → duplicate drop)."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="protokoll")
    a._unified_threads["team"]["protokoll"] = {"open": True, "messages": []}
    data, row = _row(a, "m105")
    a._atomic_write_json = lambda *a, **k: False
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    assert raised and row.exists()
    # healthy collect path confirms the id
    a._atomic_write_json = None   # restore real (bound method)
    from unittest.mock import MagicMock
    import adapter
    a.__dict__.pop("_atomic_write_json", None)
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec.get("drop_reason") == "protokoll_collected"
    assert a._is_duplicate("imsg", data)            # confirmed → re-poll drop



# ── round 12: journal transaction discipline, state-carried ids ────────


class _WriteGate:
    """Selectively fail `_atomic_write_json` by target filename."""
    def __init__(self, fail_names):
        self.fail_names = set(fail_names)

    def __call__(self, path, data):
        if any(path.name.startswith(n) for n in self.fail_names):
            return False
        import json as _json
        from hermes_bridge_sdk.files import write_private
        write_private(path, _json.dumps(data, ensure_ascii=False))
        return True


def test_journal_write_failure_blocks_flush(tmp_path):
    """If the durable journal write fails, the flush must NOT commit the
    emptied state: rollback + raise — the buffer keeps its entries."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="participant")
    a._atomic_write_json = _WriteGate(["unified_flush_journal"])
    data, row = _row(a, "m110")
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    assert raised and row.exists()
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert any(e.get("text") == "OLD" for e in back.get("buffer") or [])
    assert not (a._bridge_dir / "unified_flush_journal.json").exists()


def test_replay_persists_state_before_journal_removal(tmp_path):
    """The restart replay must persist the merged state FIRST and only
    remove the journal after that persist succeeded — a failed save keeps
    the journal for the next replay."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="participant")
    b = _restart_adapter(tmp_path)
    # fabricate a pending batch the way a crash would leave it
    b._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "J"}], 25.0, "imsg")
    assert (tmp_path / "bridge" / "unified_flush_journal.json").exists()
    b._atomic_write_json = _WriteGate(["unified_threads"])
    b._load_unified_threads()            # replay with a failing state save
    assert (tmp_path / "bridge" / "unified_flush_journal.json").exists()
    # healthy replay clears it and restores the state
    b.__dict__.pop("_atomic_write_json", None)
    b._load_unified_threads()
    back = b._unified_threads["team"]["_adaptive"]
    assert any(e.get("text") == "J" for e in back.get("buffer") or [])
    assert not (tmp_path / "bridge" / "unified_flush_journal.json").exists()


def _restart_adapter(tmp_path):
    from gateway.config import PlatformConfig
    from adapter import BridgeAdapter
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(tmp_path / "bridge")})
    b = BridgeAdapter(cfg)
    b._load_unified_threads()
    return b


def test_silent_rearm_save_failure_keeps_journal(tmp_path):
    """A failed RE-ARM persist leaves the journal intact (the restart
    replay then covers the batch)."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="silent")
    st = a._unified_threads["team"]["_adaptive"]
    p_always = a._buffer_profile_always("imsg")
    a._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "B"}],
                     p_always["digest_window"], "imsg")
    a._atomic_write_json = _WriteGate(["unified_threads"])   # re-arm save fails
    a._silent_rearm(st, "team", [{"ts": 1.0, "sender": "u1", "text": "B"}], p_always)
    # the journal must SURVIVE a failed re-arm persist (restart replay)
    assert (tmp_path / "bridge" / "unified_flush_journal.json").exists()
    a.__dict__.pop("_atomic_write_json", None)
    # and the healthy replay covers the batch:
    a._load_unified_threads()
    back = a._unified_threads["team"]["_adaptive"]
    assert any(e.get("text") == "B" for e in back.get("buffer") or [])


def test_parallel_flushes_keep_separate_batches(tmp_path):
    """Two concurrent flushes of the same thread journal as SEPARATE
    batches — a crash replays both, one batch never overwrites another."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="participant")
    bid1 = a._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "FIRST"}], 25.0, "imsg")
    bid2 = a._journal_flush("team", [{"ts": 2.0, "sender": "u1", "text": "SECOND"}], 25.0, "imsg")
    assert bid1 and bid2 and bid1 != bid2
    b = _restart_adapter(tmp_path)
    back = b._unified_threads["team"]["_adaptive"]
    texts = [e.get("text") for e in back.get("buffer") or []]
    assert "FIRST" in texts and "SECOND" in texts   # both survive
    assert not (tmp_path / "bridge" / "unified_flush_journal.json").exists()


def test_replay_uses_euid_identity_not_content(tmp_path):
    """Replay dedupe compares the durable occurrence id: the same
    sender+text at a new timestamp is a legitimate NEW message, and so is an
    identical timestamp carrying a different euid."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="participant")
    st = a._unified_threads["team"]["_adaptive"]
    st["buffer"] = [{"ts": 1000000000.0, "sender": "u1", "text": "same",
                     "euid": "EU-OLD"}]
    a._save_unified_threads()
    a._journal_flush("team", [
        {"ts": 1000000000.0, "sender": "u1", "text": "same", "euid": "EU-OLD"},
        {"ts": 1000000001.0, "sender": "u1", "text": "same", "euid": "EU-NEW"},
    ], 25.0, "imsg")
    a._load_unified_threads()
    back = a._unified_threads["team"]["_adaptive"]
    euids = sorted(e.get("euid") for e in back.get("buffer") or [])
    assert euids == ["EU-NEW", "EU-OLD"]


def test_replay_quarantines_a_pure_legacy_overlap(tmp_path):
    """An id-less batch entry sharing its exact legacy identity with the
    buffer is quarantined for an operator decision — never collapsed into
    one occurrence (both copies stay on disk)."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="participant")
    st = a._unified_threads["team"]["_adaptive"]
    st["buffer"] = [{"ts": 1000000000.0, "sender": "u1", "text": "same"}]
    a._save_unified_threads()
    a._journal_flush("team", [
        {"ts": 1000000000.0, "sender": "u1", "text": "same"},
    ], 25.0, "imsg")
    a._load_unified_threads()
    back = a._unified_threads["team"]["_adaptive"]
    assert [(e.get("text"), e.get("ts")) for e in back.get("buffer") or []] \
        == [("same", 1000000000.0)]
    qpath = tmp_path / "bridge" / "unified_flush_journal_quarantine.json"
    records = json.loads(qpath.read_text("utf-8"))["quarantined"]
    assert len(records) == 1
    assert records[0]["entries"][0]["text"] == "same"
    assert records[0]["entries"][0]["euid"]


def test_timer_dispatch_success_confirms_journal(tmp_path):
    """A successful silent timer dispatch clears its journal batch."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="silent")
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_due_silent_digests())
    jp = a._bridge_dir / "unified_flush_journal.json"
    assert not jp.exists()


def test_buffered_mid_in_state_prevents_double_buffer(tmp_path):
    """The bridge-qualified message id rides the buffer entry (one atomic
    state write): a crash-window retry of the SAME row is recognized as
    already-buffered (unlinked + confirmed), never buffered twice."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="silent")
    st = a._adaptive_state("team")
    st["digest_until"] = 9e12  # far future — machine buffers, no flush
    st["buffer"] = [{"ts": 1700000000.0, "sender": "u1", "text": "new",
                     "mid": "imsg~m120"}]
    a._save_unified_threads()
    data, row = _row(a, "m120")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec.get("drop_reason") == "already_buffered"
    assert not row.exists()
    assert a._is_duplicate("imsg", data)
    disk = json.load(open(a._bridge_dir / "unified_threads.json"))
    back = disk["team"]["_adaptive"]
    assert [e.get("text") for e in back.get("buffer") or []].count("new") == 1


def test_protokoll_persist_failure_rolls_back_append(tmp_path):
    """A failed protokoll persist rolls the in-RAM append back — the retry
    does not duplicate the collected line."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"; reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    _seed_thread(a, mode="protokoll")
    a._unified_threads["team"]["protokoll"] = {"open": True, "messages": []}
    a._atomic_write_json = _WriteGate(["unified_threads"])
    data, row = _row(a, "m121")
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    assert raised and row.exists()
    assert a._unified_threads["team"]["protokoll"]["messages"] == []
