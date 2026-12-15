"""Schema-strict read and migration of the unified thread state (S).

The state file has exactly one current schema and a documented legacy read
schema; anything else is corrupt. A corrupt or unreadable file fails
closed: its bytes are preserved, the journal replay is skipped (a
freshly derived state must never replace the original), and every state
write is refused until an operator repairs or removes the file.

Only a MISSING file reads as "no state" — that is not corruption, and the
journal is then the sole durable copy.
"""
import asyncio
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402
from adapter.state import (  # noqa: E402
    StateCorrupt,
    _validate_unified_state,
    load_unified_state,
)


@pytest.fixture(autouse=True)
def _register_platform():
    """Register ``bridge-adapter`` so ``Platform("bridge-adapter")`` resolves."""
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def __init__(self):
            self.names = []

        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(
                name=name, adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            )
            platform_registry.register(entry)
            self.names.append(name)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _state_path(tmp_path: Path) -> Path:
    return tmp_path / "bridge" / "unified_threads.json"


def _jpath(tmp_path: Path) -> Path:
    return tmp_path / "bridge" / "unified_flush_journal.json"


def _write_state(tmp_path: Path, payload) -> bytes:
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    _state_path(tmp_path).parent.mkdir(parents=True, exist_ok=True)
    _state_path(tmp_path).write_bytes(raw)
    return raw


def _entry(text, ts=1.0, sender="u1", **extra):
    return {"ts": ts, "sender": sender, "text": text, **extra}


def _thread(buffer=None, state="digesting", **extra):
    thread = {
        "mode": "silent",
        "members": {"imsg:tc": {"bridge": "imsg", "user_id": "u1"}},
        "_adaptive": {
            "state": state,
            "buffer": list(buffer or []),
            "last_msg_ts": 1.0,
            "digest_until": 0.0,
            "cooldown_until": 0.0,
        },
    }
    thread.update(extra)
    return thread


# ── a missing file is not corruption ─────────────────────────────────


def test_missing_state_file_reads_as_empty(tmp_path):
    a = _make_adapter(tmp_path)
    assert load_unified_state(_state_path(tmp_path)) == {}
    a._unified_threads = {"stale": {}}
    a._load_unified_threads()
    assert a._unified_threads == {}
    assert a._unified_state_unreadable is False
    assert a._save_unified_threads() is True     # writes stay allowed


def test_missing_state_still_replays_the_journal(tmp_path):
    """The journal is the sole durable copy when the state was never
    written — that is the supported crash window, not corruption."""
    a = _make_adapter(tmp_path)
    a._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "SOLE"}],
                     25.0, "imsg")
    b = _make_adapter(tmp_path)
    b._load_unified_threads()
    assert [e.get("text") for e in
            b._unified_threads["team"]["_adaptive"]["buffer"]] == ["SOLE"]
    assert not _jpath(tmp_path).exists()


# ── invalid bytes / I/O errors keep the bytes and block every write ──


def test_corrupt_state_bytes_are_never_replaced_by_a_journal_replay(tmp_path):
    a = _make_adapter(tmp_path)
    raw = _write_state(tmp_path, b"{corrupt")
    a._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "J"}],
                     25.0, "imsg")
    a._load_unified_threads()
    assert _state_path(tmp_path).read_bytes() == raw   # original bytes kept
    assert _jpath(tmp_path).exists()                   # replay skipped
    assert a._unified_state_unreadable is True
    assert a._unified_threads == {}


def test_corrupt_state_refuses_every_state_write(tmp_path):
    a = _make_adapter(tmp_path)
    raw = _write_state(tmp_path, b"{corrupt")
    a._load_unified_threads()
    assert a._save_unified_threads() is False
    assert _state_path(tmp_path).read_bytes() == raw


def test_corrupt_state_is_detected_on_every_restart(tmp_path):
    """Restart variants: the same procedure on every start — no derived
    state is ever written, the journal keeps its batch."""
    raw = _write_state(tmp_path, b'{"team": "not-a-thread"}')
    a = _make_adapter(tmp_path)
    a._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "J"}],
                     25.0, "imsg")
    for _ in range(2):
        b = _make_adapter(tmp_path)
        b._load_unified_threads()
        assert b._unified_state_unreadable is True
        assert _state_path(tmp_path).read_bytes() == raw
        assert _jpath(tmp_path).exists()


def test_unreadable_state_file_fails_closed(tmp_path):
    """An I/O error is not an empty state: the operation aborts instead of
    writing a fresh document over an unreadable path."""
    a = _make_adapter(tmp_path)
    _state_path(tmp_path).mkdir()          # reading a directory → OSError
    a._journal_flush("team", [{"ts": 1.0, "sender": "u1", "text": "J"}],
                     25.0, "imsg")
    a._load_unified_threads()
    assert a._unified_state_unreadable is True
    assert _state_path(tmp_path).is_dir()
    assert _jpath(tmp_path).exists()
    assert a._save_unified_threads() is False


@pytest.mark.parametrize("payload", [
    {"team": "not-a-thread"},
    {"team": {"_adaptive": "not-an-object"}},
    {"team": {"_adaptive": {"state": "exploded", "buffer": []}}},
    {"team": {"_adaptive": {"state": "active", "buffer": [{"ts": 1.0,
                                                          "sender": "u"}]}}},
    {"team": {"_adaptive": {"state": "active",
                            "buffer": [_entry("x", ts="1.0")]}}},
    {"team": {"_adaptive": {"state": "active", "buffer": [
        _entry("x", dispatched=False)]}}},
    {"team": {"_adaptive": {"state": "active", "buffer": []},
              "protokoll": {"messages": {"ts": 1.0}}}},
    {"team": {"_adaptive": {"state": "active", "buffer": []},
              "protokoll": {"messages": [{"sender": "u", "text": "x"}]}}},
    [{"team": {}}],
])
def test_schema_violations_are_corrupt(tmp_path, payload):
    raw = _write_state(tmp_path, payload)
    with pytest.raises(StateCorrupt):
        load_unified_state(_state_path(tmp_path))
    assert _state_path(tmp_path).read_bytes() == raw


def test_a_buffering_gate_never_acks_without_a_persist(tmp_path):
    """The corrupt marker reaches the gate: the buffered transition aborts
    (rollback + raise) and the row stays for the retry."""
    a = _make_adapter(tmp_path)
    raw = _write_state(tmp_path, b"{corrupt")
    a._load_unified_threads()
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
    a._unified_threads["team"] = _thread(state="digesting")
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": "m1", "sender": "u1", "text": "new",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    row = inbox / "m1.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    assert raised and row.exists()
    assert _state_path(tmp_path).read_bytes() == raw


# ── legacy read schema: accepted, migrated on the first persist ──────


def test_legacy_state_is_accepted_and_migrated_on_the_next_persist(tmp_path):
    raw = {
        "alt": {
            "mode": "protokoll",
            "members": {"imsg:u1": {"bridge": "imsg", "user_id": "u1"}},
            "_adaptive": {
                "state": "active",
                # pre-revision entry: no mid, no euid, no last_inbound_ts
                "buffer": [_entry("alt", ts=1000.0)],
                "last_msg_ts": 1000.0,
                "digest_until": 0.0,
                "cooldown_until": 0.0,
            },
            "protokoll": {"messages": [
                # numeric timestamp + absent sender_name/mid = legacy form
                {"ts": 1000.0, "sender": "u1", "text": "old"},
            ]},
        },
    }
    _write_state(tmp_path, raw)
    a = _make_adapter(tmp_path)
    a._load_unified_threads()
    st = a._unified_threads["alt"]["_adaptive"]
    assert st["buffer"][0]["euid"]                  # stamped (I4)
    message = a._unified_threads["alt"]["protokoll"]["messages"][0]
    assert message["ts"].startswith("19") or message["ts"].startswith("20")
    assert "T" in message["ts"]                     # ISO-8601, not the number
    assert message["sender_name"] == "u1"
    assert message["mid"] == ""
    assert message["euid"]
    assert a._unified_threads["alt"]["_adaptive"]["last_inbound_ts"] == 0.0
    # the accepted document is persisted in its migrated form
    assert a._save_unified_threads() is True
    on_disk = json.loads(_state_path(tmp_path).read_text("utf-8"))
    assert on_disk["alt"]["_adaptive"]["buffer"][0]["euid"] == \
        st["buffer"][0]["euid"]
    assert isinstance(on_disk["alt"]["protokoll"]["messages"][0]["ts"], str)


def test_legacy_thread_without_an_adaptive_blob_is_accepted(tmp_path):
    _write_state(tmp_path, {"plain": {"mode": "reactive",
                                      "members": {}}})
    a = _make_adapter(tmp_path)
    a._load_unified_threads()
    assert "plain" in a._unified_threads
    assert "_adaptive" not in a._unified_threads["plain"]


def _legacy_with_protocol(protocol_ts):
    return {
        "team": {
            "mode": "silent",
            "members": {"imsg:tc": {"bridge": "imsg", "user_id": "u1"}},
            "_adaptive": {
                "state": "digesting",
                "buffer": [_entry("legacy", ts=123.0)],
                "last_msg_ts": 123.0,
                "digest_until": 0.0,
                "cooldown_until": 0.0,
            },
            "protokoll": {"messages": [
                {"ts": protocol_ts, "sender": "u1", "text": "protocol"}]},
        },
    }


def _pending_batch(tmp_path):
    _jpath(tmp_path).write_text(json.dumps({"batches": [{
        "bid": "b1", "name": "team", "window": 25.0, "bridge": "imsg",
        "ts": 123.0,
        "entries": [{"ts": 1.0, "sender": "u1", "text": "other",
                     "euid": "new"}],
    }]}), encoding="utf-8")


def test_first_replay_persist_writes_the_fully_migrated_state(tmp_path):
    """N7: the replay persist is a state write — it must store the target
    schema (euid stamped, protocol ts ISO, protocol defaults), not the
    legacy read form."""
    _write_state(tmp_path, _legacy_with_protocol(123.0))
    _pending_batch(tmp_path)
    a = _make_adapter(tmp_path)
    a._load_unified_threads()
    on_disk = json.loads(_state_path(tmp_path).read_text("utf-8"))
    disk_buffer = on_disk["team"]["_adaptive"]["buffer"]
    assert [e["text"] for e in disk_buffer] == ["other", "legacy"]
    assert all(isinstance(e.get("euid"), str) and e["euid"]
               for e in disk_buffer)
    message = on_disk["team"]["protokoll"]["messages"][0]
    assert isinstance(message["ts"], str) and "T" in message["ts"]
    assert message["sender_name"] == "u1"
    assert message["mid"] == ""
    assert message.get("euid")
    assert not _jpath(tmp_path).exists()
    ram_buffer = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e["euid"] for e in ram_buffer] == \
        [e["euid"] for e in disk_buffer]


def test_invalid_protocol_iso_fails_before_any_mutation(tmp_path):
    """N7: a non-ISO protocol timestamp aborts the load BEFORE the replay
    persist or the journal delete: both files stay byte-identical."""
    raw = _write_state(tmp_path, _legacy_with_protocol("definitely-not-iso"))
    _pending_batch(tmp_path)
    a = _make_adapter(tmp_path)
    a._load_unified_threads()
    assert _state_path(tmp_path).read_bytes() == raw
    assert _jpath(tmp_path).exists()
    assert a._unified_state_unreadable is True
    assert a._save_unified_threads() is False


def test_out_of_range_protocol_ts_fails_before_any_mutation(tmp_path):
    """N7: a numeric timestamp that cannot be converted (OverflowError)
    aborts the migration on a copy, before S is overwritten or J removed."""
    raw = _write_state(tmp_path, _legacy_with_protocol(1e100))
    _pending_batch(tmp_path)
    a = _make_adapter(tmp_path)
    a._load_unified_threads()          # must not raise
    assert _state_path(tmp_path).read_bytes() == raw
    assert _jpath(tmp_path).exists()
    assert a._unified_state_unreadable is True
    assert a._save_unified_threads() is False


def test_migrated_document_is_validated_before_the_persist():
    """The target-schema validation is the gate the migration must pass."""
    data = {"t": {"_adaptive": {"state": "active", "buffer": [
        _entry("x")]}}}
    with pytest.raises(StateCorrupt):
        _validate_unified_state({"t": {"_adaptive": {"state": "active",
                                                     "buffer": [{"ts": 1.0}]}}})
    _validate_unified_state(data)                   # the valid form passes
