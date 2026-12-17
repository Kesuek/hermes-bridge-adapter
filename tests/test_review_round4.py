"""Regressions from the fourth review round (F10 relay outbox hand-off).

Each test pins one corrected expectation for the reproduced fault probes:
stable retry identity, durable hand-off state that survives the wrapper
unlink, fail-closed validation of existing outbox entries, and a canonical
unambiguous (target, identity) encoding.
"""
import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests"), str(ROOT / "wrappers")]
import test_funnel as f
import test_journal as j
from hermes_bridge_sdk.loops import drain_outbox_once


@pytest.fixture(autouse=True)
def _register_platform():
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            platform_registry.register(PlatformEntry(
                name=name,
                adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            ))

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


@pytest.fixture
def a(tmp_path):
    obj = f._make_adapter(tmp_path)
    f._seed_thread(obj, mode="participant")
    obj.handle_message = AsyncMock()
    return obj


def _member(a, bridge, chat_id, key=None):
    key = key or f"{bridge}:{chat_id}"
    a._unified_threads["team"]["members"][key] = {
        "bridge": bridge, "chat_id": chat_id, "user_id": "u2"}
    a._save_unified_threads()
    return a


def _outbox(a, bridge):
    d = a._bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def _attempt(a, row):
    with pytest.raises(RuntimeError):
        asyncio.run(a._process_incoming("imsg", *row))


# ── Finding 1: stable retry identity ─────────────────────────────────


def test_f10_unkeyed_row_retry_reuses_one_outbox_entry(tmp_path):
    a = f._make_adapter(tmp_path)
    f._seed_thread(a, mode="participant")
    _member(a, "a2a", "other")
    a._relay_progress_note = lambda *x: False
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    row = f._row(a, "m1", "hello")
    for _ in range(2):
        _attempt(a, row)
    files = _outbox(a, "a2a")
    keys = [json.loads(p.read_text(encoding="utf-8"))["metadata"]["dedupe_key"]
            for p in files]
    assert len(files) == 1, [p.name for p in files]
    assert len(set(keys)) == 1 and keys[0].startswith("bdk1-")
    assert row[1].exists()


def test_f10_unkeyed_mirror_key_is_stable_across_attempts(tmp_path):
    a = f._make_adapter(tmp_path)
    f._seed_thread(a, mode="participant")
    _member(a, "a2a", "other")
    calls = []

    async def fake_relay(*args, **kw):
        calls.append(kw.get("dedupe_key"))
        return False

    a._relay_to_other_members = fake_relay
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    row = f._row(a, "m1", "hello")
    for _ in range(2):
        _attempt(a, row)
    assert len(calls) == 2
    assert calls[0] == calls[1], calls
    assert calls[0].startswith("bdk1-")


def _relay(a, dedupe_key="stable", progress_key="p", sender="U", text="hi"):
    return asyncio.run(a._relay_to_other_members(
        "team", "imsg", sender, text,
        dedupe_key=dedupe_key, progress_key=progress_key))


def _progress(a):
    return a._relay_progress_load()


# ── Finding 3: corrupt/empty existing entry fails closed ─────────────


@pytest.mark.parametrize("content", ["", "{broken"])
def test_f10_corrupt_existing_outbox_is_not_success(a, content):
    _member(a, "a2a", "other")
    assert _relay(a) is False
    file, = _outbox(a, "a2a")
    a._relay_progress_reset()
    file.write_text(content, encoding="utf-8")
    before = file.read_bytes()
    assert _relay(a) is True, "corrupt existing entry must fail closed"
    assert file.read_bytes() == before, "corrupt entry must not be rewritten"
    recs = _progress(a).get("p", {})
    assert recs.get("a2a~other", {}).get("state") != "created", recs
    file.unlink()
    assert _relay(a) is False
    valid, = _outbox(a, "a2a")
    assert json.loads(valid.read_text(encoding="utf-8"))["text"] == "U wrote: hi"
    sent = []
    drain_outbox_once(
        "a2a", lambda *args: sent.append(args), once=True,
        outbox_dir=valid.parent)
    assert sent == [("other", "U wrote: hi", [])]


@pytest.mark.parametrize("field,value", [
    ("target", "a2a~evil"),
    ("text", "[U] tampered"),
    ("id", "out_deadbeef"),
])
def test_f10_mismatched_existing_payload_fails_closed(a, field, value):
    _member(a, "a2a", "other")
    assert _relay(a) is False
    file, = _outbox(a, "a2a")
    a._relay_progress_reset()
    payload = json.loads(file.read_text(encoding="utf-8"))
    payload[field] = value
    file.write_text(json.dumps(payload), encoding="utf-8")
    before = file.read_bytes()
    assert _relay(a) is True, "identity mismatch must fail closed"
    assert file.read_bytes() == before
    assert "a2a~other" not in _progress(a).get("p", {})


# ── Finding 4: canonical (target, identity) encoding ─────────────────


def test_f10_distinct_targets_and_keys_do_not_collide(a):
    a._unified_threads["team"]["members"] = {
        "one": {"bridge": "a2a", "chat_id": "x"},
        "two": {"bridge": "a2a", "chat_id": "x|y"},
    }
    assert _relay(a, "y|z", "y|z", text="first") is False
    assert _relay(a, "z", "z", text="second") is False
    files = _outbox(a, "a2a")
    rows = sorted(
        (json.loads(p.read_text(encoding="utf-8"))["target"],
         json.loads(p.read_text(encoding="utf-8"))["text"])
        for p in files)
    assert len(files) == 4, rows
    assert rows == sorted([
        ("a2a~x", "U wrote: first"), ("a2a~x|y", "U wrote: first"),
        ("a2a~x", "U wrote: second"), ("a2a~x|y", "U wrote: second"),
    ])
    ids = [json.loads(p.read_text(encoding="utf-8"))["id"] for p in files]
    assert len(set(ids)) == 4, ids
    progress = _progress(a)
    assert set(progress["y|z"]) == {"a2a~x", "a2a~x|y"}
    assert set(progress["z"]) == {"a2a~x", "a2a~x|y"}


def _sent_items(a, bridge="a2a"):
    sent = []
    d = a._bridge_dir / "outbox" / bridge
    drain_outbox_once(
        bridge, lambda target, text, att: sent.append((target, text)),
        once=True, outbox_dir=d)
    return sent


# ── Finding 2: durable hand-off survives the wrapper unlink ──────────


def test_f10_failed_note_is_failed_and_drained_entry_not_resent(a):
    _member(a, "a2a", "other")
    a._relay_progress_note = lambda *x: False
    assert _relay(a) is True, "progress note failure must not read as success"
    file, = _outbox(a, "a2a")
    sent = _sent_items(a)
    assert len(sent) == 1 and not file.exists()
    assert _relay(a) is False, "created + file gone means already handed off"
    assert _outbox(a, "a2a") == []
    assert _sent_items(a) == []


def test_f10_keyed_retry_after_live_wrapper_drain_no_duplicate(tmp_path):
    a = f._make_adapter(tmp_path)
    f._seed_thread(a, mode="participant")
    _member(a, "a2a", "other")
    a._relay_progress_note = lambda *x: False
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    row = f._row(a, "m2", "hello", dedupe_key="stable")
    _attempt(a, row)
    sent = _sent_items(a)
    assert len(sent) == 1 and sent[0][0] == "other"

    b = j._restart_adapter(a._bridge_dir.parent)
    b._load_unified_threads()
    b._is_user_allowed = lambda *args: True
    b._relay_progress_note = lambda *x: False
    b.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    _attempt(b, row)
    assert len(_sent_items(b)) == 0
    b.handle_message = AsyncMock()
    receipt = asyncio.run(b._process_incoming("imsg", *row))
    assert receipt["delivered_to_agent"] is True and not row[1].exists()
    assert len(_sent_items(b)) == 0
    assert len(sent) == 1


def test_f10_intent_write_failure_creates_no_outbox_and_reports_failed(a):
    _member(a, "a2a", "other")
    a._relay_progress_set = lambda *args, **kwargs: False
    assert _relay(a) is True
    assert _outbox(a, "a2a") == []


def test_f10_retry_promotes_intent_after_created_write_failure(a):
    _member(a, "a2a", "other")
    real_set = a._relay_progress_set
    state = {"fail_created": True}

    def flaky(pkey, target, value, **kwargs):
        if value == "created" and state["fail_created"]:
            state["fail_created"] = False
            return False
        return real_set(pkey, target, value, **kwargs)

    a._relay_progress_set = flaky
    assert _relay(a) is True
    # F10 fix 3 invariant: a visible outbox entry exists only after the
    # durable created marker landed. The failed created write leaves the
    # staged entry invisible for the wrapper.
    assert _outbox(a, "a2a") == []
    staged = list((a._bridge_dir / "outbox" / "a2a").glob("*.staged"))
    assert len(staged) == 1
    assert _progress(a)["p"]["a2a~other"]["state"] == "intent"
    assert _relay(a) is False
    file, = _outbox(a, "a2a")
    assert _progress(a)["p"]["a2a~other"]["state"] == "created"
    assert [p for p in (a._bridge_dir / "outbox" / "a2a").glob("*.staged")] == []


def test_f10_intent_without_file_creates_on_retry(a):
    _member(a, "a2a", "other")
    real_write = a._write_outbox
    state = {"fail": True}

    async def flaky_write(*args, **kw):
        if state["fail"]:
            state["fail"] = False
            return SimpleNamespace(success=False, error="boom")
        return await real_write(*args, **kw)

    a._write_outbox = flaky_write
    assert _relay(a) is True
    assert _outbox(a, "a2a") == []
    assert _progress(a)["p"]["a2a~other"]["state"] == "intent"
    assert _relay(a) is False
    assert len(_outbox(a, "a2a")) == 1
    assert _progress(a)["p"]["a2a~other"]["state"] == "created"


def test_f10_orphan_valid_entry_is_adopted_as_created(a):
    _member(a, "a2a", "other")
    assert _relay(a) is False
    file, = _outbox(a, "a2a")
    a._relay_progress_reset()
    assert _relay(a) is False
    assert _outbox(a, "a2a") == [file]
    assert _progress(a)["p"]["a2a~other"]["state"] == "created"
