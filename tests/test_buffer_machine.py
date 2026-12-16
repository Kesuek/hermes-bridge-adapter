"""Tests: ONE generic adaptive buffer machine.

Unified adaptive and silent mode are unified onto
``_buffer_note``/``_buffer_render``/``_buffer_flush`` with per-bridge
profiles resolved via the v2.0.1 pattern
(``bridge_<name>_<key>`` → env → default).

The a2a digest moves into the wrapper (SDK engine
``a2a_digest.py``, covered by ``test_a2a_digest_engine.py``). The core
machine keeps its GENERIC series trigger (no in-core caller anymore —
pinned here via hand-built profiles), serves the unified regimes only,
and the one flush timer sweeps silent-mode threads only.

P2 acceptance groups (task body):
- Relay first        — the relay fires BEFORE a message is buffered.
- silent-Flush-Marker — every silent flush carries the read-only marker.
- Dedupe keys        — the dedupe ledger precedes the buffer; buffered
  messages keep their ledger entry (replay → dedupe_key_seen).
- Migration          — pre-machine states (adaptive blocks in
  unified_threads.json) still load and continue.
- Unauthorized never buffered — machine-wide rule (v2.0.1 a2a behavior).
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


@pytest.fixture(autouse=True)
def _register_platform():
    """Register ``bridge-adapter`` so Platform("bridge-adapter") resolves."""
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def __init__(self):
            self.names = []

        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(
                name=name,
                adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{
                    k: v for k, v in kwargs.items()
                    if k not in ("adapter_factory", "check_fn")
                },
            )
            platform_registry.register(entry)
            self.names.append(name)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path, extra: dict = None) -> BridgeAdapter:
    """Build a BridgeAdapter wired to a temporary bridge_dir."""
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    base = {"bridge_dir": str(bridge_dir)}
    base.update(extra or {})
    cfg = PlatformConfig(enabled=True, extra=base)
    return BridgeAdapter(cfg)


SILENT_MARKER = "[Silent digest — read only, do not reply]"


def _mk_thread(a: BridgeAdapter, name: str = "team") -> str:
    """imsg+talk members; a2a member too (mirrors test_t274)."""
    a._load_unified_threads()
    a._cmd_unified_create("imsg", {"sender": "alex", "chat": {"id": "u1"}}, name)
    a._cmd_unified_join("talk", {"sender": "anja", "chat": {"id": "t1"}}, name)
    a._cmd_unified_join("a2a", {"sender": "n1", "chat": {"id": "n1"}}, name)
    return name


def _proc(a: BridgeAdapter, bridge: str, data: dict, filepath: Path):
    """Run _process_incoming and return its receipt."""

    async def run():
        return await a._process_incoming(bridge, dict(data), filepath)

    return asyncio.run(run())


def _msg(text: str, chat_id: str = "u1", **kw) -> dict:
    d = {"sender": "alex", "text": text, "chat": {"id": chat_id, "type": "direct"}}
    d.update(kw)
    return d


def _all_outbox(a: BridgeAdapter, bridge: str) -> list[dict]:
    d = a._bridge_dir / "outbox" / bridge
    if not d.exists():
        return []
    return [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted(d.glob("*.json"), key=lambda p: p.stat().st_mtime)
    ]


# ── Relay first (relay runs BEFORE buffering) ────────────────────────


def test_relay_fires_before_buffer_swallows(tmp_path):
    """Silent mode buffers the agent turn — the HUMAN relay copy must
    still reach the other member bridges."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    receipt = _proc(a, "imsg", _msg("moin zusammen"), tmp_path / "r1.json")

    assert receipt["drop_reason"] == "silent_buffered"
    assert a.handle_message.await_count == 0  # no agent turn
    relay_copies = [
        d for d in _all_outbox(a, "talk") if "moin zusammen" in d.get("text", "")
    ]
    assert relay_copies, "relay must fire BEFORE the buffer swallows"
    assert "[alex]" in relay_copies[0]["text"]  # unified handle display


def test_relay_fires_before_buffer_swallows_adaptive(tmp_path):
    """participant mode + open window: buffer receipt, relay still out."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a.handle_message = AsyncMock()
    st = a._adaptive_state(name)
    st["state"] = "digesting"
    st["digest_until"] = time.time() + 60
    st["cooldown_until"] = 0.0

    receipt = _proc(a, "imsg", _msg("hi from imsg"), tmp_path / "r2.json")

    assert receipt["drop_reason"] == "adaptive_digest_buffered"
    assert a.handle_message.await_count == 0
    relay_copies = [
        d for d in _all_outbox(a, "talk") if "hi from imsg" in d.get("text", "")
    ]
    assert relay_copies, "relay must fire even while the thread is digesting"


# ── silent-Flush-Marker ──────────────────────────────────────────────


def test_silent_idle_flush_carries_read_only_marker(tmp_path):
    """Timer-side silent flush: one turn, [System:] header + marker."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    _proc(a, "imsg", _msg("eins"), tmp_path / "s1.json")
    _proc(a, "imsg", _msg("zwei"), tmp_path / "s2.json")
    st = a._unified_threads[name]["_adaptive"]
    assert st["state"] == "digesting" and len(st["buffer"]) == 2

    # window elapsed, cooldown clear → the merged timer flushes it
    st["digest_until"] = time.time() - 1
    asyncio.run(a._flush_due_silent_digests())

    a.handle_message.assert_awaited_once()
    ev = a.handle_message.await_args.args[0]
    assert "[System: 2 messages from 1 users]" in ev.text
    assert SILENT_MARKER in ev.text
    assert "eins" in ev.text and "zwei" in ev.text
    st = a._unified_threads[name]["_adaptive"]
    assert st["state"] == "active"
    assert st["buffer"] == []
    assert st["cooldown_until"] > time.time()  # next flush deferred


def test_silent_entry_flush_carries_read_only_marker(tmp_path):
    """Entry-side silent flush: the bundle rides the CURRENT dispatch."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    _proc(a, "imsg", _msg("eins"), tmp_path / "s1.json")
    st = a._unified_threads[name]["_adaptive"]
    st["digest_until"] = time.time() - 1
    receipt = _proc(a, "imsg", _msg("zwei"), tmp_path / "s2.json")

    assert a.handle_message.await_count == 1
    ev = a.handle_message.await_args.args[0]
    assert SILENT_MARKER in ev.text
    assert "eins" in ev.text and "zwei" in ev.text  # ONE turn: message joined
    assert receipt["delivered_to_agent"] is True
    assert receipt["drop_reason"] is None


# ── Dedupe keys × buffer ─────────────────────────────────────────────


def test_dedupe_key_dropped_before_buffer(tmp_path):
    """A replayed mirror copy is dropped by the dedupe ledger BEFORE the
    buffer would swallow it — the buffer never grows off the loop."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    keyed = _msg("loopy", metadata={"dedupe_key": "hop-1"})
    r1 = _proc(a, "imsg", keyed, tmp_path / "k1.json")
    assert r1["drop_reason"] == "silent_buffered"

    replay = _proc(a, "imsg", keyed, tmp_path / "k1-replay.json")
    assert replay["drop_reason"] == "dedupe_key_seen"
    assert a.handle_message.await_count == 0
    st = a._unified_threads[name]["_adaptive"]
    assert len(st["buffer"]) == 1  # unchanged by the replay


def test_keyed_buffered_message_is_ledgered_immediately(tmp_path):
    """First sighting of a dedupe key is recorded at INGEST — even if
    the message then goes into the digest buffer (crash-safe once-only)."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")

    r = _proc(a, "imsg", _msg("persistieren", metadata={"dedupe_key": "kk"}),
              tmp_path / "kk.json")
    assert r["drop_reason"] == "silent_buffered"
    assert "dk~kk" in a._dedup_map
    # and the ledger survives: a fresh adapter sees the key (restart)
    from gateway.config import PlatformConfig

    b = BridgeAdapter(PlatformConfig(
        enabled=True, extra={"bridge_dir": str(a._bridge_dir)}
    ))
    b._load_dedup_map()  # (normally done by connect())
    assert b._is_seen_dedupe_key("kk")


# ── Unauthorized wird nie gebuffert (machine-wide, v2.0.1) ───────────


def test_unauthorized_silent_sender_falls_through(tmp_path):
    """Silent mode must buffer ONLY authorized traffic: an unauthorized
    sender is never buffered and falls through to the normal path (the
    core gateway gate decides pairing/decline)."""
    a = _make_adapter(tmp_path, extra={"bridge_imsg_allowed_users": "imsg~alex"})
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    r = _proc(a, "imsg", _msg("stranger hello", chat_id="u1", sender="stranger"),
              tmp_path / "u1.json")

    assert a.handle_message.await_count == 1  # normal path (gateway decides)
    assert r["drop_reason"] is None  # not an adapter drop, not a buffer receipt
    st = a._unified_threads[name].get("_adaptive", {})  # never initialized
    assert st.get("buffer") in ([], None)  # never buffered
    assert st.get("state", "idle") != "digesting"


def test_unauthorized_adaptive_sender_falls_through(tmp_path):
    """participant adaptive: an unauthorized sender is never buffered."""
    a = _make_adapter(tmp_path, extra={"bridge_imsg_allowed_users": "imsg~alex"})
    name = _mk_thread(a)
    a.handle_message = AsyncMock()
    st = a._adaptive_state(name)
    st["state"] = "digesting"
    st["digest_until"] = time.time() + 60
    st["cooldown_until"] = 0.0

    r = _proc(a, "imsg", _msg("hi", sender="intruder"), tmp_path / "u2.json")

    assert a.handle_message.await_count == 1
    assert r["drop_reason"] is None  # not an adapter drop, not a buffer receipt
    st = a._adaptive_state(name)
    assert len(st["buffer"]) == 0  # never entered the persisted digest state


def test_unauthorized_plain_bridge_message_reaches_gateway(tmp_path):
    """Normal (non-command) unauthorized bridge traffic is never dropped by
    the adapter: the auth predicate gates side effects only, the message
    reaches the gateway whose core gate decides pairing/decline."""
    a = _make_adapter(tmp_path, extra={"bridge_imsg_allowed_users": "imsg~alex"})
    a.handle_message = AsyncMock()

    r = _proc(a, "imsg", _msg("hello there", chat_id="u9", sender="stranger"),
              tmp_path / "u9.json")

    assert a.handle_message.await_count == 1
    assert r["delivered_to_agent"] is True
    assert r["drop_reason"] is None


def test_authorized_silent_sender_is_still_buffered(tmp_path):
    """The machine-wide guard keeps the v2.0.1 flow intact for the
    authorized case: auth → buffer."""
    a = _make_adapter(tmp_path, extra={"bridge_imsg_allowed_users": "imsg~alex"})
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    r = _proc(a, "imsg", _msg("hi"), tmp_path / "au1.json")
    assert r["drop_reason"] == "silent_buffered"
    assert len(a._adaptive_state(name)["buffer"]) == 1


# ── v2.0.1-Konfigmuster: bridge_<name>_* → env → default ─────────────


def test_buffer_param_env_override(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path)
    monkeypatch.setenv("BRIDGE_BUFFER_DIGEST_WINDOW", "5")
    assert a._buffer_param("imsg", "buffer_digest_window", 60.0) == 5.0


def test_buffer_param_bridge_extra_beats_env(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path, extra={"bridge_imsg_buffer_digest_window": "7"})
    monkeypatch.setenv("BRIDGE_BUFFER_DIGEST_WINDOW", "5")
    assert a._buffer_param("imsg", "buffer_digest_window", 60.0) == 7.0


def test_buffer_param_bad_value_uses_default(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path)
    monkeypatch.setenv("BRIDGE_BUFFER_COOLDOWN", "banana")
    assert a._buffer_param("imsg", "buffer_cooldown", 10.0) == 10.0


def test_series_trigger_generic_profile(tmp_path):
    """The machine's generic series trigger stays a machine capability
    (no in-core caller since the wrapper split — the a2a wrapper runs its own
    engine) and keeps its fixed-window semantics: gap <= serie_gap opens
    the window, the buffer flushes on the fixed deadline."""
    a = _make_adapter(tmp_path)
    series = {
        "trigger": "series", "ts_key": "last_inbound_ts",
        "serie_gap": 20.0, "digest_window": 25.0, "burst_cap": 8,
        "cooldown": 10.0, "sliding": False,
        "window_30": 0.0, "window_60": 0.0, "threshold_30": 0, "threshold_60": 0,
        "header": "[Series: {n} messages from {peer}]", "marker": "",
    }
    st = _adaptive_blank()
    now = time.time()
    st["last_inbound_ts"] = now - 120  # isolated → gap far over the series gap
    act, detail = a._buffer_note(st, "u1", "m1", series, peer="P1")
    assert (act, detail) == ("dispatch", "")
    act, detail = a._buffer_note(st, "u1", "m2", series, peer="P1")
    assert act == "buffer" and detail == "flip"
    # fixed window: buffering more does NOT re-arm the deadline
    act, detail = a._buffer_note(st, "u1", "m3", series, peer="P1")
    assert act == "buffer"
    st["digest_until"] = time.time() - 1  # window elapsed → due
    out = a._buffer_flush(st, series, peer="P1")
    assert out is not None and out[0].startswith("[Series: 2 messages from P1]")
    assert "m2" in out[0] and "m3" in out[0]
    assert st["state"] == "active" and st["buffer"] == []


def test_series_trigger_sliding_off_keeps_hard_deadline(tmp_path):
    """sliding=False: buffered messages never push the flush deadline out."""
    a = _make_adapter(tmp_path)
    series = {
        "trigger": "series", "ts_key": "last_inbound_ts",
        "serie_gap": 20.0, "digest_window": 25.0, "burst_cap": 0,
        "cooldown": 0.0, "sliding": False,
        "window_30": 0.0, "window_60": 0.0, "threshold_30": 0, "threshold_60": 0,
        "header": "[Series: {n}]", "marker": "",
    }
    st = _adaptive_blank()
    now = time.time()
    st["last_inbound_ts"] = now - 5  # gap under the series gap → flip
    act, detail = a._buffer_note(st, "u1", "m1", series, peer="P1")
    assert act == "buffer" and detail == "flip"
    st = _adaptive_blank()
    st["state"] = "digesting"
    st["digest_until"] = now + 1.0
    st["last_inbound_ts"] = now
    for i in range(3):
        a._buffer_note(st, "u1", f"x{i}", series, peer="P1")
    # the deadline did NOT move out after 3 more buffered messages
    assert st["digest_until"] == pytest.approx(now + 1.0)


def _adaptive_blank() -> dict:
    """A blank machine state (the shape _adaptive_state initializes)."""
    return {
        "state": "active", "buffer": [],
        "last_msg_ts": 0.0, "last_inbound_ts": 0.0,
        "digest_until": 0.0, "cooldown_until": 0.0,
    }


def test_unified_burst_cap_off_by_default(tmp_path):
    """v2.0.1 unified semantics: no burst cap — long open windows just
    keep buffering until the (sliding) window elapses."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a.handle_message = AsyncMock()
    st = a._adaptive_state(name)
    st["state"] = "digesting"
    st["digest_until"] = time.time() + 9999
    st["cooldown_until"] = 0.0
    for i in range(25):
        r = _proc(a, "imsg", _msg(f"m{i}"), tmp_path / f"c{i}.json")
        assert r["drop_reason"] == "adaptive_digest_buffered"
    assert a.handle_message.await_count == 0
    assert len(a._adaptive_state(name)["buffer"]) == 25


def test_unified_burst_cap_opt_in_flushes(tmp_path, monkeypatch):
    """buffer_burst_cap > 0 enables the machine's burst flush for
    unified threads (a2a had it all along)."""
    monkeypatch.setenv("BRIDGE_BUFFER_BURST_CAP", "2")
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a.handle_message = AsyncMock()
    st = a._adaptive_state(name)
    st["state"] = "digesting"
    st["digest_until"] = time.time() + 9999  # window would never elapse
    st["cooldown_until"] = 0.0

    r1 = _proc(a, "imsg", _msg("m1"), tmp_path / "b1.json")
    assert r1["drop_reason"] == "adaptive_digest_buffered"
    r2 = _proc(a, "imsg", _msg("m2"), tmp_path / "b2.json")
    assert a.handle_message.await_count == 1  # burst flush = ONE turn
    ev = a.handle_message.await_args.args[0]
    assert "[System: 2 messages from 1 users]" in ev.text
    assert "m1" in ev.text and "m2" in ev.text
    st = a._adaptive_state(name)
    assert st["state"] == "active"
    assert st["cooldown_until"] > time.time()


# ── Migration ohne Bruch ─────────────────────────────────────────────


def test_legacy_unified_adaptive_state_still_works(tmp_path):
    """A pre-machine ``_adaptive`` block (no last_inbound_ts) loads and
    continues: buffered message appended, flush-on-entry produces the
    [System:] bundle with both messages."""
    bridge_dir = tmp_path / "bridge"
    threads = {
        "alt": {
            "created_by": "alex",
            "mode": "participant",
            "members": {"imsg:u1": {"bridge": "imsg", "user_id": "alex",
                                    "user_name": "alex"}},
            "_adaptive": {
                "state": "digesting",
                "buffer": [{"ts": time.time() - 2, "sender": "alex", "text": "alt"}],
                "last_msg_ts": time.time() - 2,
                "digest_until": time.time() + 60,
                "cooldown_until": 0.0,
            },
        },
    }
    (bridge_dir / "unified_threads.json").parent.mkdir(parents=True, exist_ok=True)
    (bridge_dir / "unified_threads.json").write_text(
        json.dumps(threads), encoding="utf-8"
    )
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    a._load_unified_threads()
    a.handle_message = AsyncMock()

    r = _proc(a, "imsg", _msg("neu"), tmp_path / "m1.json")
    assert r["drop_reason"] == "adaptive_digest_buffered"
    assert len(a._unified_threads["alt"]["_adaptive"]["buffer"]) == 2

    # window elapses → next inbound flushes the legacy buffer as ONE turn
    a._unified_threads["alt"]["_adaptive"]["digest_until"] = time.time() - 1
    r2 = _proc(a, "imsg", _msg("letzte"), tmp_path / "m2.json")
    assert a.handle_message.await_count == 1
    ev = a.handle_message.await_args.args[0]
    assert "[System: 3 messages from 1 users]" in ev.text
    assert "alt" in ev.text and "neu" in ev.text and "letzte" in ev.text
    assert r2["delivered_to_agent"] is True


def test_machine_writes_both_timestamp_keys(tmp_path):
    """Versionless schema extension: the machine keeps the native key
    per family and mirrors it, so old states load under new code and
    new states load under (pre-P3) old code."""
    a = _make_adapter(tmp_path)
    now = time.time()
    a._buffer_note(a._adaptive_state("t1"), "alex", "hi", a._buffer_profile_frequency(""))
    st1 = a._adaptive_state("t1")
    assert st1["last_msg_ts"] >= now - 5
    assert st1["last_inbound_ts"] >= now - 5  # mirrored for round-trips


# ── ONE flush timer ──────────────────────────────────────────────────


def test_flush_timer_sweeps_silent_windows(tmp_path):
    """The ONE flush task's sweep covers the silent-mode thread store
    (the a2a digest timers live in the wrapper engine)."""
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._cmd_unified_mode("imsg", {"sender": "alex"}, name, "silent")
    a.handle_message = AsyncMock()

    # silent thread: buffer + due window
    _proc(a, "imsg", _msg("solo"), tmp_path / "f1.json")
    ast = a._adaptive_state(name)
    ast["digest_until"] = time.time() - 1

    asyncio.run(a._flush_due_silent_digests())

    a.handle_message.assert_awaited_once()
    texts = [c.args[0].text for c in a.handle_message.await_args_list]
    assert any(SILENT_MARKER in t for t in texts)

# ── Review 2026-12-10 fixes ──────────────────────────────────────────


def test_ledger_prune_and_bundle_excludes_dispatched(tmp_path):
    """Ledger hygiene: dispatched entries (pre-2.5.0 semantics) must not
    grow the state unbounded and must never re-appear in a bundle."""
    a = _make_adapter(tmp_path)
    st = a._adaptive_state("t1")
    p = a._buffer_profile_frequency("")
    now = time.time()
    # 100 already-dispatched ledger entries, one per 5 minutes going back
    for i in range(100):
        st["buffer"].append(
            {"ts": now - (i + 1) * 300.0, "sender": "alex",
             "text": f"old {i}", "dispatched": True})
    st["state"] = "active"
    st["last_msg_ts"] = now - 300.0
    st["last_inbound_ts"] = now - 300.0
    for i in range(4):
        a._buffer_note(st, "alex", f"new {i}", p)
    # the 100 old entries are pruned (>= max(window_30, window_60) old);
    # new 0/1 stay as dispatched ledger, new 2/3 are digest material
    assert st["state"] == "digesting"
    assert len(st["buffer"]) == 4
    st["digest_until"] = time.time() - 1.0
    st["cooldown_until"] = 0.0
    text, entries = a._buffer_flush(st, p)
    # new 0/1/2 were dispatched individually (threshold_30=3 counts before
    # the append) — only the flip message plus digesting entries bundle
    assert len(entries) == 1
    assert [m["text"] for m in entries] == ["new 3"]
    assert "[System: 1 messages from 1 users]" in text
    assert "old " not in text and all("new 0" not in m["text"] for m in entries)
    assert st["buffer"] == []


def _mk_silent_thread(a, name):
    """Persisted silent thread mid-digest, as it would survive a restart."""
    now = time.time()
    st = {
        "state": "digesting",
        "buffer": [
            {"ts": now - 120.0, "sender": "alex", "text": "restart me 1"},
            {"ts": now - 60.0, "sender": "alex", "text": "restart me 2"},
        ],
        "digest_until": now - 30.0,  # already elapsed pre-restart
        "cooldown_until": 0.0,
        "last_msg_ts": now - 120.0,
        "last_inbound_ts": now - 120.0,
    }
    a._unified_threads[name] = {
        "created_by": "alex", "mode": "silent",
        "members": {"imsg:u1": {"bridge": "imsg", "user_id": "alex",
                                "user_name": "alex"}},
        "_adaptive": st,
    }
    return st


def test_timer_flushes_persisted_due_window_after_restart(tmp_path):
    """Restart case: an already-elapsed digest window flushes on the
    next timer pass without any new inbound message."""
    a = _make_adapter(tmp_path)
    st = _mk_silent_thread(a, "t1")
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_due_silent_digests())
    assert a.handle_message.await_count == 1
    ev = a.handle_message.await_args.args[0]
    assert "restart me 1" in ev.text and "restart me 2" in ev.text
    assert "Silent digest" in ev.text
    after = a._unified_threads["t1"]["_adaptive"]
    assert after["state"] == "active" and after["buffer"] == []


def test_dispatch_failure_re_arms_bundle(tmp_path):
    """At-least-once: a failed digest dispatch puts the bundle entries
    back into the state and re-arms the window — nothing is lost."""
    a = _make_adapter(tmp_path)
    st = _mk_silent_thread(a, "t1")
    a.handle_message = AsyncMock(side_effect=RuntimeError("session down"))
    asyncio.run(a._flush_due_silent_digests())
    after = a._unified_threads["t1"]["_adaptive"]
    assert after["state"] == "digesting"
    assert [m["text"] for m in after["buffer"]] == ["restart me 1", "restart me 2"]
    assert after["digest_until"] > time.time()
    assert a.handle_message.await_count == 1


# ── Release findings: buffer-machine fixes ───────────────────────────


def test_dispatch_failure_keeps_entries_buffered_during_await(tmp_path):
    """At-least-once during the await: entries a poller buffered while a
    digest dispatch was in flight must survive the failure re-arm (the
    former code REPLACED the buffer with the failed batch, discarding
    already-stamped messages whose inbox rows were gone)."""

    a = _make_adapter(tmp_path)
    st = _mk_silent_thread(a, "t1")

    def _race_then_fail(event):
        st["buffer"].append(
            {"ts": time.time(), "sender": "alex", "text": "race entry"})
        raise RuntimeError("session down")

    a.handle_message = AsyncMock(side_effect=_race_then_fail)
    asyncio.run(a._flush_due_silent_digests())
    after = a._unified_threads["t1"]["_adaptive"]
    texts = [m["text"] for m in after["buffer"]]
    assert "restart me 1" in texts and "restart me 2" in texts
    assert "race entry" in texts
    assert after["digest_until"] > time.time()


def test_burst_cap_flushes_on_window_open(tmp_path, monkeypatch):
    """A window-opening entry counts toward the burst cap: with cap=1 the
    first buffered message flushes immediately instead of waiting for
    another inbound or the timer (the cap means 'flush at N', not 'flush
    from the second buffered message on')."""
    monkeypatch.setenv("BRIDGE_BUFFER_BURST_CAP", "1")
    a = _make_adapter(tmp_path)
    st = a._adaptive_state("t1")
    p = dict(a._buffer_profile_always(""))
    action, meta = a._buffer_note(st, "alex", "first", p)
    assert action == "flush"
    assert st["state"] == "active" and st["buffer"] == []


def test_burst_cap_counts_only_undelivered(tmp_path, monkeypatch):
    """Dispatched ledger entries (already received as singles) do not
    advance the burst counter: with 3 ledger entries and cap 8, the
    machine flushes after 8 UNDELIVERED buffered messages, not after 5."""
    monkeypatch.setenv("BRIDGE_BUFFER_BURST_CAP", "8")
    a = _make_adapter(tmp_path)
    st = a._adaptive_state("t1")
    p = dict(a._buffer_profile_frequency(""))
    now = time.time()
    for i in range(3):
        st["buffer"].append({"ts": now - (i + 1) * 30.0, "sender": "alex",
                             "text": f"old {i}", "dispatched": True})
    st["state"] = "digesting"
    st["cooldown_until"] = 0.0
    st["digest_until"] = now + 9999.0
    for i in range(7):
        action, meta = a._buffer_note(st, "alex", f"new {i}", p)
        assert action == "buffer"  # 5 pending must NOT flush via old count 8
    action, meta = a._buffer_note(st, "alex", "new 7", p)
    assert action == "flush"
    assert "old " not in meta


def test_timer_flush_uses_per_bridge_cooldown(tmp_path):
    """The idle flush timer resolves the thread's BRIDGE profile (not a
    bridge-agnostic one): a per-bridge cooldown governs the post-flush
    cooldown of timer flushes too."""
    a = _make_adapter(tmp_path, extra={"bridge_imsg_buffer_cooldown": "120"})
    a._extra["allow_all"] = "true"
    name = _mk_thread(a)
    a._unified_threads[name] = {
        "created_by": "x", "mode": "silent",
        "members": {"imsg:u1": {"bridge": "imsg", "user_id": "u1",
                                "user_name": "u1"}},
        "_adaptive": {
            "state": "digesting",
            "buffer": [{"ts": time.time() - 10, "sender": "u1", "text": "s1"}],
            "digest_until": time.time() - 1,
            "cooldown_until": 0.0,
            "last_msg_ts": time.time() - 10,
            "last_inbound_ts": time.time() - 10,
        },
    }
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_due_silent_digests())
    st = a._unified_threads[name]["_adaptive"]
    assert st["state"] == "active" and st["buffer"] == []
    assert st["cooldown_until"] - time.time() >= 100  # 120 s cooldown, not 10


# ── durable occurrence ids (I2/I4) ───────────────────────────────────


def test_buffer_note_assigns_a_durable_occurrence_id(tmp_path):
    """Every buffered occurrence carries its ``euid`` from the moment it is
    noted — before any acknowledgement, persist or journal write."""
    a = _make_adapter(tmp_path)
    st = a._adaptive_state("t1")
    a._buffer_note(st, "alex", "hi", a._buffer_profile_always("imsg"),
                   mid="imsg~m1")
    entry = st["buffer"][-1]
    assert isinstance(entry["euid"], str) and len(entry["euid"]) == 32
    assert entry["mid"] == "imsg~m1"


def test_two_identical_occurrences_get_distinct_ids(tmp_path, monkeypatch):
    """Two genuine occurrences with identical sender/text/timestamp are two
    messages: distinct ids, and the bundle renders both."""
    fixed = 1700000000.0
    monkeypatch.setattr(time, "time", lambda: fixed)
    a = _make_adapter(tmp_path)
    st = a._adaptive_state("t1")
    p = a._buffer_profile_always("imsg")
    a._buffer_note(st, "alex", "same", p)
    a._buffer_note(st, "alex", "same", p)
    euids = [e["euid"] for e in st["buffer"]]
    assert len(set(euids)) == 2
    text, entries = a._buffer_render(st, p)
    assert [e["text"] for e in entries] == ["same", "same"]
    assert text.count("[alex] same") == 2


def test_euid_survives_persist_and_restart(tmp_path):
    """The id is persisted with the entry and re-read unchanged: it is the
    identity the replay and the re-arm merge on."""
    a = _make_adapter(tmp_path)
    st = a._adaptive_state("t1")
    a._buffer_note(st, "alex", "hi", a._buffer_profile_always("imsg"))
    euid = st["buffer"][-1]["euid"]
    a._unified_threads["t1"]["mode"] = "silent"
    a._unified_threads["t1"]["members"] = {
        "imsg:u1": {"bridge": "imsg", "user_id": "alex"}}
    assert a._save_unified_threads() is True
    b = _make_adapter(tmp_path)
    b._load_unified_threads()
    assert b._unified_threads["t1"]["_adaptive"]["buffer"][-1]["euid"] == euid


def test_timer_rearm_merges_by_euid_not_content(tmp_path):
    """TF re-arm: two buffered occurrences with identical content but
    distinct ids both come back after a failed dispatch — and a repeated
    failure does not duplicate them."""
    a = _make_adapter(tmp_path)
    now = time.time()
    st = {
        "state": "digesting",
        "buffer": [
            {"ts": now - 120.0, "sender": "alex", "text": "same",
             "euid": "EU-1"},
            {"ts": now - 120.0, "sender": "alex", "text": "same",
             "euid": "EU-2"},
        ],
        "digest_until": now - 30.0,
        "cooldown_until": 0.0,
        "last_msg_ts": now - 120.0,
        "last_inbound_ts": now - 120.0,
    }
    a._unified_threads["t1"] = {
        "created_by": "alex", "mode": "silent",
        "members": {"imsg:u1": {"bridge": "imsg", "user_id": "alex"}},
        "_adaptive": st,
    }
    a.handle_message = AsyncMock(side_effect=RuntimeError("session down"))
    asyncio.run(a._flush_due_silent_digests())
    after = a._unified_threads["t1"]["_adaptive"]
    assert sorted(e["euid"] for e in after["buffer"]) == ["EU-1", "EU-2"]
    # a second failed pass re-arms the same two occurrences, never four
    after["digest_until"] = time.time() - 1.0
    asyncio.run(a._flush_due_silent_digests())
    assert sorted(e["euid"] for e in after["buffer"]) == ["EU-1", "EU-2"]
    assert [e["text"] for e in after["buffer"]] == ["same", "same"]
