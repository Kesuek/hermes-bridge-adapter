"""Gate unification on the flush journal and the unified state helpers.

The silent, participant and protocol branches share ONE implementation:
the buffered gate (probe → note → journal → checked persist → consume) and
the snapshot/rollback helpers of ``adapter/state.py``. These tests pin the
contract those branches owe the durable state:

* the state-carried message id is bridge-qualified (stored and compared),
* a delivered ledger copy is never already-buffered evidence,
* a failed persist rolls the whole transition back and re-raises (both
  buffering modes — never a raw-text dispatch out of a buffering mode),
* the flush-on-entry re-arm context carries the PRE-note buffer only,
* the timer restore restores the complete machine blob, not a subset.
"""
import asyncio
import json
import sys
import time
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402
from adapter.config import _qualified_mid  # noqa: E402
from adapter.state import (  # noqa: E402
    _adaptive_restore,
    _adaptive_snapshot,
    _messages_restore,
    _messages_snapshot,
)


@pytest.fixture(autouse=True)
def _register_platform():
    """Register ``bridge-adapter`` so ``Platform("bridge-adapter")`` resolves."""
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(
                name=name, adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            )
            platform_registry.register(entry)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


class _WriteGate:
    """Selectively fail ``_atomic_write_json`` by target filename prefix."""

    def __init__(self, fail_names):
        self.fail_names = set(fail_names)

    def __call__(self, path, data):
        if any(path.name.startswith(n) for n in self.fail_names):
            return False
        path.write_text(json.dumps(data, ensure_ascii=False), "utf-8")
        return True


def _entry(text, ts=None, sender="u1", **extra):
    return {"ts": time.time() if ts is None else ts, "sender": sender,
            "text": text, **extra}


def _jpath(tmp_path: Path) -> Path:
    return tmp_path / "bridge" / "unified_flush_journal.json"


def _disk_state(tmp_path: Path) -> dict:
    return json.loads(
        (tmp_path / "bridge" / "unified_threads.json").read_text("utf-8"))


def _row(a, mid, text="new"):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": "u1", "text": text,
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


def _seed_thread(a, mode="silent", buffer=None, state=None):
    """A unified thread with a registry-backed bridge (the gate needs it)."""
    reg = a._bridge_dir / "registry"
    reg.mkdir(exist_ok=True)
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
    st = a._adaptive_state("team")
    thread = a._unified_threads["team"]
    thread["mode"] = mode
    thread["members"] = {"imsg:tc": {"bridge": "imsg", "user_id": "u1"}}
    st["buffer"] = list(buffer or [])
    st["state"] = state or ("digesting" if buffer else "active")
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    return st


# ── the shared snapshot/rollback helpers ─────────────────────────────


def test_adaptive_snapshot_restores_the_whole_blob():
    """A rollback restores exactly the pre-transition blob, entry dicts
    included — a later in-place edit must not leak into the snapshot."""
    st = {
        "state": "digesting",
        "buffer": [{"ts": 1.0, "sender": "u1", "text": "OLD",
                    "mid": "imsg~m1"}],
        "last_msg_ts": 1.0,
        "last_inbound_ts": 1.0,
        "digest_until": 30.0,
        "cooldown_until": 0.0,
    }
    pre = _adaptive_snapshot(st)
    # a transition mutates the blob in place, nested entries included
    st["state"] = "active"
    st["buffer"][0]["text"] = "MUTATED"
    st["buffer"].append({"ts": 2.0, "sender": "u1", "text": "NEW"})
    st["digest_until"] = 99.0
    st["stray"] = True
    _adaptive_restore(st, pre)
    assert st == pre
    assert st["buffer"][0]["text"] == "OLD"
    assert [e["text"] for e in st["buffer"]] == ["OLD"]
    assert "stray" not in st


def test_adaptive_snapshot_values_are_independent_copies():
    st = {"buffer": [{"ts": 1.0, "sender": "u1", "text": "OLD"}]}
    pre = _adaptive_snapshot(st)
    st["buffer"][0]["text"] = "MUTATED"
    assert pre["buffer"][0]["text"] == "OLD"


def test_messages_snapshot_rolls_back_a_protocol_append():
    prot = {"open": True, "messages": [{"ts": "2026-01-01T00:00:00+00:00",
                                        "sender": "u1", "text": "OLD",
                                        "mid": "imsg~m1"}]}
    pre_messages = _messages_snapshot(prot)
    prot["messages"].append({"ts": "2026-01-01T00:00:01+00:00",
                             "sender": "u1", "text": "NEW",
                             "mid": "imsg~m2"})
    prot["messages"][0]["text"] = "MUTATED"
    _messages_restore(prot, pre_messages)
    assert [m["text"] for m in prot["messages"]] == ["OLD"]
    assert prot["messages"][0]["mid"] == "imsg~m1"
    assert prot["open"] is True


def test_qualified_mid_is_idempotent():
    assert _qualified_mid("imsg", "m1") == "imsg~m1"
    assert _qualified_mid("imsg", "imsg~m1") == "imsg~m1"
    assert _qualified_mid("imsg", "") == ""
    assert _qualified_mid("", "m1") == "m1"


# ── the buffered gate: state-carried qualified id ────────────────────


def test_silent_gate_buffers_the_qualified_mid(tmp_path):
    """The buffered entry carries the bridge-qualified id — the same form
    the ledger uses and the probe compares."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="silent")
    a.handle_message = AsyncMock()
    data, row = _row(a, "m300")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "silent_buffered"
    assert not row.exists()
    buffer = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert [(e["text"], e["mid"]) for e in buffer] == [("new", "imsg~m300")]
    assert a._is_duplicate("imsg", data)        # durable → confirmed
    a.handle_message.assert_not_awaited()


def test_participant_gate_buffers_the_qualified_mid(tmp_path):
    """The window-opening entry carries the qualified id as well."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="participant")
    st["buffer"] = [_entry("old 0"), _entry("old 1"), _entry("old 2")]
    a._save_unified_threads()
    a.handle_message = AsyncMock()
    data, row = _row(a, "m301")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "adaptive_frequency_buffered"
    buffer = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert (buffer[-1]["text"], buffer[-1]["mid"]) == ("new", "imsg~m301")


def test_participant_ledger_copy_carries_the_qualified_mid(tmp_path):
    """The dispatched single-turn ledger copy keeps the qualified id too
    (the frequency accounting reads it later). The dispatch path appends
    the ledger copy in RAM only — it is persisted with the next state
    write, exactly as before."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="participant")
    a.handle_message = AsyncMock()
    data, row = _row(a, "m302")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True
    buffer = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert buffer[-1]["dispatched"] is True
    assert buffer[-1]["mid"] == "imsg~m302"


def test_dispatched_ledger_copy_is_not_already_buffered_evidence(tmp_path):
    """L5: a ledger copy is a delivered single turn — it never makes the
    retry of its row look already-buffered."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="participant")
    st["buffer"] = [_entry("already delivered", mid="imsg~m500",
                           dispatched=True)]
    a._save_unified_threads()
    a.handle_message = AsyncMock()
    data, row = _row(a, "m500")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True   # dispatched, not dropped
    a.handle_message.assert_awaited_once()
    assert not row.exists()


def test_legacy_bare_mid_is_attributed_evidence(tmp_path):
    """A pre-revision BARE state id is adopted when it is attributable: the
    single-bridge thread makes ``m501`` unambiguously ``imsg~m501``, so the
    crash-window retry is dropped as already-buffered instead of buffered a
    second time (the state-carried id is the durable evidence, I1/L4)."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent")
    st["digest_until"] = time.time() + 3600.0   # window open → would buffer
    st["buffer"] = [_entry("already held", mid="m501")]
    a._save_unified_threads()
    a.handle_message = AsyncMock()
    data, row = _row(a, "m501")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "already_buffered"
    assert not row.exists()
    buffer = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert [e.get("mid") for e in buffer] == ["m501"]     # no second copy
    a.handle_message.assert_not_awaited()


def test_bare_mid_is_not_evidence_when_its_bridge_is_ambiguous(tmp_path):
    """A thread that spans bridges cannot attribute a bare local id (a local
    id is unique per bridge only, I1): the retry is NOT dropped — a wrong
    drop would lose the message, a repeated one is the bounded duplicate
    window."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent")
    a._unified_threads["team"]["members"] = {
        "imsg:tc": {"bridge": "imsg", "user_id": "u1"},
        "telegram:tc": {"bridge": "telegram", "user_id": "u1"},
    }
    st["digest_until"] = time.time() + 3600.0
    st["buffer"] = [_entry("already held", mid="m501")]
    a._save_unified_threads()
    a.handle_message = AsyncMock()
    data, row = _row(a, "m501")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "silent_buffered"
    buffer = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert "imsg~m501" in [e.get("mid") for e in buffer]
    assert "m501" in [e.get("mid") for e in buffer]        # legacy kept


def test_merged_member_address_makes_the_bare_mid_ambiguous(tmp_path):
    """N3: a member's merged ``addresses`` span another bridge too.

    A pre-revision bare mid is attributable only when the thread's member
    addresses resolve to ONE bridge. Here the member's primary key is
    imsg but a merged discord address exists, so the bare local id
    ``collision`` could be either bridge's id. The incoming imsg row is a
    DISTINCT message: it must be buffered, never suppressed as
    already-buffered (a wrong drop loses a message).
    """
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent")
    a._unified_threads["team"]["members"] = {
        "imsg:tc": {
            "bridge": "imsg", "chat_id": "tc", "user_id": "u1",
            "addresses": [
                {"bridge": "imsg", "chat_id": "tc", "user_id": "u1"},
                {"bridge": "discord", "chat_id": "tc2", "user_id": "u1"},
            ],
        },
    }
    st["digest_until"] = time.time() + 3600.0
    st["buffer"] = [_entry("discord-original", mid="collision")]
    a._save_unified_threads()
    a.handle_message = AsyncMock()
    data, row = _row(a, "collision", text="imsg-distinct")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "silent_buffered"
    assert not row.exists()
    buffer = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert [(e["text"], e.get("mid")) for e in buffer] == [
        ("discord-original", "collision"),
        ("imsg-distinct", "imsg~collision"),
    ]


def test_restart_qualifies_the_bare_legacy_mid(tmp_path):
    """The load migration rewrites an attributable bare id into its
    qualified form on the next persist, so the file converges on the
    current schema (I1)."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent")
    st["buffer"] = [_entry("already held", mid="m510")]
    a._save_unified_threads()
    a._load_unified_threads()
    assert a._unified_threads["team"]["_adaptive"]["buffer"][0]["mid"] == \
        "imsg~m510"
    a._save_unified_threads()
    buffer = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert [e.get("mid") for e in buffer] == ["imsg~m510"]


# ── protocol collection: qualified id + unified restore ──────────────


def test_protokoll_gate_collects_the_qualified_mid_and_dedupes(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="protokoll")
    a._unified_threads["team"]["protokoll"] = {"open": True, "messages": []}
    data, row = _row(a, "m600")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "protokoll_collected"
    messages = _disk_state(tmp_path)["team"]["protokoll"]["messages"]
    assert [(m["text"], m["mid"]) for m in messages] == [("new", "imsg~m600")]
    # crash window: the state persisted, the ledger confirmation did not.
    # The state-carried qualified mid is the evidence then — drop, never
    # double-log.
    a._dedup_map.clear()
    row.write_text(json.dumps(data), encoding="utf-8")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "protokoll_collected"
    assert len(_disk_state(tmp_path)["team"]["protokoll"]["messages"]) == 1


def test_protokoll_persist_failure_restores_the_message_list(tmp_path):
    """The unified message helper restores the pre-append list exactly."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="protokoll")
    a._unified_threads["team"]["protokoll"] = {
        "open": True,
        "messages": [{"ts": "2026-01-01T00:00:00+00:00", "sender": "u1",
                      "sender_name": "u1", "text": "OLD", "mid": "imsg~m1"}],
    }
    a._save_unified_threads()
    a._atomic_write_json = _WriteGate(["unified_threads"])
    data, row = _row(a, "m601")
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    finally:
        a.__dict__.pop("_atomic_write_json", None)
    assert raised and row.exists()
    messages = a._unified_threads["team"]["protokoll"]["messages"]
    assert [m["text"] for m in messages] == ["OLD"]


# ── the unified persist-failure abort on both buffering modes ────────


def test_silent_gate_persist_failure_rolls_back_and_keeps_the_row(tmp_path):
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent")
    st["digest_until"] = time.time() + 3600.0
    a._save_unified_threads()
    before = _disk_state(tmp_path)
    a.handle_message = AsyncMock()
    a._atomic_write_json = _WriteGate(["unified_threads"])
    data, row = _row(a, "m700")
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    finally:
        a.__dict__.pop("_atomic_write_json", None)
    assert raised and row.exists()
    a.handle_message.assert_not_awaited()
    assert a._unified_threads["team"]["_adaptive"] == \
        before["team"]["_adaptive"]              # RAM == disk again
    assert not _jpath(tmp_path).exists()


def test_flush_on_entry_journals_and_arms_the_pre_note_buffer_only(tmp_path):
    """G4: the journal batch and the re-arm context carry the PRE-note
    buffer; the current row rides the bundle text, never the re-arm."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent", state="active",
                      buffer=[_entry("OLD", ts=time.time() - 5.0)])
    st["digest_until"] = 0.0
    a._save_unified_threads()
    p = a._buffer_profile_always("imsg")
    a._buffer_profile_always = lambda bridge: dict(p, burst_cap=1)
    seen = {}

    async def _handoff(event):
        seen["txn"] = a._active_txn
        seen["text"] = event.text

    a.handle_message = _handoff
    data, row = _row(a, "m800")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True
    assert [e["text"] for e in seen["txn"].flush["entries"]] == ["OLD"]
    assert "OLD" in seen["text"] and "m800" not in str(seen["txn"].flush)
    assert "new" in seen["text"]            # current row in the bundle
    assert not _jpath(tmp_path).exists()    # marked + popped after handoff


# ── timer restore is the complete machine blob ───────────────────────


def test_timer_journal_failure_restores_the_complete_blob(tmp_path):
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent", buffer=[
        _entry("restart me 1", ts=time.time() - 120.0),
        _entry("restart me 2", ts=time.time() - 60.0,
               mid="imsg~m900", dispatched=True),
    ])
    st["digest_until"] = time.time() - 30.0     # due
    a._save_unified_threads()
    before = _disk_state(tmp_path)["team"]["_adaptive"]
    a.handle_message = AsyncMock()
    a._atomic_write_json = _WriteGate(["unified_flush_journal"])
    asyncio.run(a._flush_due_silent_digests())
    assert a._unified_threads["team"]["_adaptive"] == before
    a.handle_message.assert_not_awaited()
    assert not _jpath(tmp_path).exists()


def test_legacy_state_id_dedupes_the_retry_after_a_real_restart(tmp_path):
    """Crash after the state write, before the ledger confirm, on a REAL
    pre-revision state file: the restart re-reads the bare id, qualifies it
    and drops the retry — no second buffer entry, no ledger entry needed."""
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    legacy = {
        "team": {
            "mode": "silent",
            "created_by": "u1",
            "members": {"imsg:tc": {"bridge": "imsg", "user_id": "u1"}},
            "_adaptive": {
                "state": "digesting",
                "buffer": [{"ts": time.time() - 5.0, "sender": "u1",
                            "text": "old", "mid": "m3"}],
                "last_msg_ts": time.time() - 5.0,
                "digest_until": time.time() + 3600.0,
                "cooldown_until": 0.0,
            },
        },
    }
    (bridge_dir / "unified_threads.json").write_text(
        json.dumps(legacy), encoding="utf-8")
    a = _make_adapter(tmp_path)
    a._is_user_allowed = lambda bridge, uid: True
    a._load_unified_threads()                  # the restart
    a.handle_message = AsyncMock()
    assert a._dedup_map == {}                  # the confirm never landed
    data, row = _row(a, "m3")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["drop_reason"] == "already_buffered"
    buffer = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("mid") for e in buffer] == ["imsg~m3"]


def test_identical_occurrences_are_not_collapsed_by_the_gate(tmp_path):
    """Two rows that look identical (same sender/text/ts) are two messages:
    each buffered occurrence carries its own id (I2)."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, mode="silent")
    st["digest_until"] = time.time() + 3600.0
    a._save_unified_threads()
    a.handle_message = AsyncMock()
    for mid in ("m801", "m802"):
        data, row = _row(a, mid, text="same")
        rec = asyncio.run(a._process_incoming("imsg", data, row))
        assert rec["drop_reason"] == "silent_buffered"
    buffer = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e["text"] for e in buffer] == ["same", "same"]
    assert len({e["euid"] for e in buffer}) == 2
