"""Tests for the wrapper-side a2a digest engine.

The engine (``wrappers/hermes_bridge_sdk/a2a_digest.py``) coalesces a2a
requests BEFORE the inbox write: the core receives only single-message or
bundle files and no longer holds any a2a digest code paths of its own.
These tests pin the v2.0.1 semantics (defaults 20/25/8, cooldown 10, the
cooldown gates flushes, never interactive singles), the
SDK state-file pattern (atomic write + tolerant load + legacy migration)
and the deterministic bundle id (crash-race idempotency).
"""
import json
import os
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "wrappers"))

from hermes_bridge_sdk.files import write_private  # noqa: E402
from hermes_bridge_sdk.a2a_digest import (  # noqa: E402
    A2aDigest,
    DIGEST_BURST_CAP,
    DIGEST_COOLDOWN,
    DIGEST_SERIE_GAP,
    DIGEST_WINDOW,
    RECENT_IDS_LIMIT,
    _file_safe,
    _head_digest,
    _legacy_progress_id,
    _syn_identity,
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """Digest knobs default off-env for every test (single-knob tests opt in)."""
    for name in ("A2A_SERIE_GAP", "A2A_DIGEST_WINDOW", "A2A_BURST_CAP",
                 "A2A_COOLDOWN", "A2A_DIGEST_ALLOWLIST"):
        monkeypatch.delenv(name, raising=False)


def _bridge(tmp_path: Path) -> Path:
    d = tmp_path / "bridge"
    d.mkdir(exist_ok=True)
    return d


def _inbox_files(d: Path) -> list:
    inbox = d / "inbox" / "a2a"
    return sorted(inbox.glob("*.json")) if inbox.exists() else []


def _read_all(d: Path) -> list:
    return [json.loads(p.read_text("utf-8")) for p in _inbox_files(d)]


# ── defaults + knobs ─────────────────────────────────────────────────


def _legacy_state_shape():
    """The pre-P3 core state shape (no bridge/chat_type attribution)."""
    return {"state": "digesting", "buffer": [], "last_msg_ts": 0.0,
            "last_inbound_ts": 0.0, "digest_until": 0.0, "cooldown_until": 0.0}


def test_v201_defaults(tmp_path):
    """The v2.0.1 a2a digest defaults travel with the engine: 20/25/8 (+10)."""
    assert DIGEST_SERIE_GAP == 20.0
    assert DIGEST_WINDOW == 25.0
    assert DIGEST_BURST_CAP == 8
    assert DIGEST_COOLDOWN == 10.0
    d = A2aDigest(_bridge(tmp_path))
    assert d.serie_gap == 20.0
    assert d.digest_window == 25.0
    assert d.burst_cap == 8
    assert d.cooldown == 10.0


def test_knob_env_overrides(tmp_path, monkeypatch):
    monkeypatch.setenv("A2A_SERIE_GAP", "5")
    monkeypatch.setenv("A2A_BURST_CAP", "3")
    monkeypatch.setenv("A2A_COOLDOWN", "0")
    d = A2aDigest(_bridge(tmp_path))
    assert d.serie_gap == 5.0
    assert d.burst_cap == 3
    assert d.cooldown == 0.0


def test_knob_bad_env_uses_default(tmp_path, monkeypatch):
    monkeypatch.setenv("A2A_DIGEST_WINDOW", "banana")
    d = A2aDigest(_bridge(tmp_path))
    assert d.digest_window == 25.0


# ── decision machine (v2.0.1 series semantics) ───────────────────────


def test_first_message_dispatches_quiet_channel(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    assert d.note("P1", "P1", "hello") == "dispatch"
    assert _inbox_files(tmp_path / "bridge") == []  # wrapper writes singles


def test_series_opens_window_and_buffers(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    assert d.note("P1", "P1", "m1") == "dispatch"
    assert d.note("P1", "P1", "m2") == "buffer"
    st = d.state("P1")
    assert st["state"] == "digesting"
    assert len(st["buffer"]) == 1
    assert st["buffer"][0]["text"] == "m2"


def test_isolated_message_dispatches_again(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    # backdate the previous inbound so the gap exceeds the series gap
    d.state("P1")["last_inbound_ts"] = time.time() - 120
    assert d.note("P1", "P1", "m2") == "dispatch"


def test_burst_cap_flushes_regardless(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    assert d.note("P1", "P1", "m2") == "buffer"
    d.state("P1")["digest_until"] = time.time() + 9999  # only the cap decides
    for i in range(6):
        assert d.note("P1", "P1", f"b{i}") == "buffer"
    assert d.note("P1", "P1", "b7") == "flush"
    st = d.state("P1")
    assert st["state"] == "active" and st["buffer"] == []
    assert st["cooldown_until"] > time.time()  # post-flush cooldown armed
    files = _inbox_files(tmp_path / "bridge")
    assert len(files) == 1
    msg = json.loads(files[0].read_text("utf-8"))
    assert msg["text"].startswith("[a2a digest: 8 messages from P1]")
    assert "m2" in msg["text"] and "b7" in msg["text"]


def test_cooldown_defers_flush_but_never_the_single(tmp_path):
    """Cooldown divergence: the post-flush cooldown gates only flushes — an
    isolated message during cooldown still dispatches immediately."""
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    assert d.note("P1", "P1", "m2") == "buffer"
    d.state("P1")["digest_until"] = time.time() - 1
    assert d.note("P1", "P1", "m3") == "flush"  # cooldown armed
    assert d.state("P1")["cooldown_until"] > time.time()
    # isolated message (gap > series gap) during the cooldown: dispatch
    d.state("P1")["last_inbound_ts"] = time.time() - 60
    assert d.note("P1", "P1", "solo") == "dispatch"


# ── bundle inbox file contract ───────────────────────────────────────


def test_bundle_file_is_one_ordinary_inbox_json(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("PEER", "PEER", "m1")
    assert d.note("PEER", "PEER", "m2") == "buffer"
    d.state("PEER")["digest_until"] = time.time() - 1
    assert d.note("PEER", "PEER", "m3") == "flush"
    files = _inbox_files(tmp_path / "bridge")
    assert len(files) == 1
    msg = json.loads(files[0].read_text("utf-8"))
    assert msg["type"] == "message"
    assert msg["sender"] == "PEER"
    assert msg["chat"] == {"id": "PEER", "type": "direct", "name": "PEER"}
    assert msg["attachments"] == []
    assert msg["reply_to"] is None
    assert msg["metadata"]["a2a_digest"] is True
    assert msg["metadata"]["a2a_digest_count"] == 2  # the buffered series (m2+m3)
    # the bundle id doubles as the ingest-ledger key
    assert msg["metadata"]["dedupe_key"] == msg["id"]
    assert msg["id"].startswith("a2a_digest_")
    # 0600 + no temp litter (SDK state/file contract)
    assert (files[0].stat().st_mode & 0o777) == 0o600
    assert not list((tmp_path / "bridge" / "inbox" / "a2a").glob("*.tmp"))


def test_window_elapsed_next_entry_flushes_bundle_with_both_texts(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    assert d.note("P1", "P1", "m2") == "buffer"
    d.state("P1")["digest_until"] = time.time() - 1  # elapsed before m3
    assert d.note("P1", "P1", "m3") == "flush"
    msg = json.loads(_inbox_files(tmp_path / "bridge")[0].read_text("utf-8"))
    assert msg["text"].startswith("[a2a digest: 2 messages from P1]")
    assert "m2" in msg["text"] and "m3" in msg["text"]
    assert "[HH:MM]" not in msg["text"]  # real local timestamps


# ── state file: atomic write, both ts keys, tolerant load ────────────


def test_state_file_exists_0600_and_mirrors_both_ts_keys(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    sf = tmp_path / "bridge" / "state" / "a2a_digest_states.json"
    assert sf.exists()
    assert (sf.stat().st_mode & 0o777) == 0o600
    data = json.loads(sf.read_text("utf-8"))
    st = data["P1"]
    now = time.time()
    # versionless schema extension (P2 contract): BOTH ts keys written
    assert now - 5 <= st["last_inbound_ts"] <= now + 5
    assert now - 5 <= st["last_msg_ts"] <= now + 5
    assert st["state"] == "active"


def test_state_survives_engine_reload(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    assert d.note("P1", "P1", "m2") == "buffer"
    b = A2aDigest(_bridge(tmp_path))
    st = b.state("P1")
    assert st["state"] == "digesting"
    assert st["buffer"][0]["text"] == "m2"


def test_corrupt_state_file_starts_fresh(tmp_path):
    d = _bridge(tmp_path)
    sf = d / "state" / "a2a_digest_states.json"
    sf.parent.mkdir(parents=True, exist_ok=True)
    sf.write_text("{ broken json", encoding="utf-8")
    e = A2aDigest(d)
    assert e.note("P1", "P1", "m1") == "dispatch"  # no crash, fresh state


def test_recent_ids_ring_is_bounded(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    for i in range(300):
        d.note(f"P{i}", f"P{i}", f"m{i}", msg_id=f"id{i}")
    sf = tmp_path / "bridge" / "state" / "a2a_digest_states.json"
    data = json.loads(sf.read_text("utf-8"))
    assert len(data["_recent_ids"]) <= 256
    assert data["_recent_ids"][-1] == "id299"


# ── idempotency (ack-retry must not double-count) ────────────────────


def test_retry_of_dispatched_request_is_idempotent(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    assert d.note("P1", "P1", "m1", msg_id="a2a_req1") == "dispatch"
    # same id again (request file survived a crash before the ack)
    assert d.note("P1", "P1", "m1", msg_id="a2a_req1") == "dispatch"
    assert len(_inbox_files(tmp_path / "bridge")) == 0  # singles ride wrapper
    st = d.state("P1")
    assert st["buffer"] == []
    # the retry did NOT count as a series: a follow-up msg 1 s later must
    # open the window fresh and buffer exactly ONE entry (m2), not two
    assert d.note("P1", "P1", "m2", msg_id="a2a_req2") == "buffer"
    assert len(d.state("P1")["buffer"]) == 1


def test_retry_of_buffered_request_is_idempotent(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="a2a_req1")
    assert d.note("P1", "P1", "m2", msg_id="a2a_req2") == "buffer"
    # request m2 retries (ack lost): no second buffer entry
    assert d.note("P1", "P1", "m2", msg_id="a2a_req2") == "buffer"
    assert len(d.state("P1")["buffer"]) == 1


def test_bundle_id_stable_and_deterministic(tmp_path):
    """The bundle id is a pure function of (peer, rendered text): two
    flushes of a byte-identical buffered series produce the same file name,
    so a crash-race rewrite overwrites in place and the core's id
    dedupe collapses any already-consumed redelivery (at-least-once)."""
    from hermes_bridge_sdk.a2a_digest import _bundle_id, _render_bundle_text

    buffer = [
        {"ts": time.time() - 3, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": time.time() - 1, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    text = _render_bundle_text(buffer, "P1")
    assert _bundle_id("P1", text) == _bundle_id("P1", text)
    # a different peer → a different id even for identical text
    assert _bundle_id("P2", text) != _bundle_id("P1", text)


def test_bundle_first_then_state_reset_crash_race(tmp_path):
    """Crash-safety: the bundle file is written BEFORE the state reset is
    persisted. A crash in between leaves a digesting state on disk; the
    re-flush re-renders the identical buffer → identical bundle id → the
    SAME file name (no phantom second bundle for the same series)."""
    d = _bridge(tmp_path)
    fixed_buffer = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000002.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    state = {
        "P1": {
            "state": "digesting",
            "buffer": fixed_buffer,
            "last_msg_ts": 1700000002.0,
            "last_inbound_ts": 1700000002.0,
            "digest_until": 1700000002.0 - 1,  # window already elapsed
            "cooldown_until": 0.0,
        }
    }
    sf = d / "state" / "a2a_digest_states.json"
    sf.parent.mkdir(parents=True, exist_ok=True)
    sf.write_text(json.dumps(state), encoding="utf-8")

    e1 = A2aDigest(d)
    written = e1.flush_due()
    assert set(written) == {"P1"}
    first = json.loads(_inbox_files(d)[0].read_text("utf-8"))

    # crash-race replay: the on-disk state reverts to the unchanged
    # digesting snapshot and the timer re-flushes it
    sf.write_text(json.dumps(state), encoding="utf-8")
    e2 = A2aDigest(d)
    e2.flush_due()
    files = _inbox_files(d)
    assert len(files) == 1  # deterministic id → byte-identical overwrite
    again = json.loads(files[0].read_text("utf-8"))
    assert again["id"] == first["id"]
    assert again["text"] == first["text"]


# ── timer side ───────────────────────────────────────────────────────


def test_timer_flushes_idle_bundle(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="r1")
    d.note("P1", "P1", "m2", msg_id="r2")
    d.state("P1")["digest_until"] = time.time() - 1
    written = d.flush_due()
    assert set(written) == {"P1"}
    assert "[a2a digest: 1 messages from P1]" in written["P1"]
    assert "m2" in written["P1"]  # m1 was a live single, only m2 buffered
    assert d.state("P1")["state"] == "active"


def test_timer_defers_during_cooldown(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="r1")
    d.note("P1", "P1", "m2", msg_id="r2")
    d.state("P1")["cooldown_until"] = time.time() + 9999
    assert d.flush_due() == {}
    assert d.state("P1")["state"] == "digesting"


def test_timer_resets_window_without_buffer_without_file(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="r1")
    d.note("P1", "P1", "m2", msg_id="r2")
    st = d.state("P1")
    st["digest_until"] = time.time() - 1
    st["buffer"] = []  # degenerate: window due but nothing buffered
    assert d.flush_due() == {}
    assert d.state("P1")["state"] == "active"
    assert _inbox_files(tmp_path / "bridge") == []


def test_timer_multi_peer_sweep(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    for peer in ("PA", "PB"):
        d.note(peer, peer, "m1", msg_id=f"{peer}1")
        d.note(peer, peer, "m2", msg_id=f"{peer}2")
        d.state(peer)["digest_until"] = time.time() - 1
    written = d.flush_due()
    assert set(written) == {"PA", "PB"}
    assert len(_inbox_files(tmp_path / "bridge")) == 2


def test_allowlist_strict_mode_never_buffers_unlisted(tmp_path, monkeypatch):
    """Strict mode (v2.0.1 rule held wrapper-side): with A2A_DIGEST_ALLOWLIST
    set, listed peers coalesce; an unlisted peer NEVER gets buffered, never
    bundled, and leaves NO state entry — the core gate decides per file."""
    monkeypatch.setenv("A2A_DIGEST_ALLOWLIST", "E4W3CBWQ,  RYBFNMET")
    d = A2aDigest(_bridge(tmp_path))
    assert d.allowlist == frozenset({"E4W3CBWQ", "RYBFNMET"})
    assert d.note("E4W3CBWQ", "E4W3CBWQ", "m1") == "dispatch"
    assert d.note("E4W3CBWQ", "E4W3CBWQ", "m2") == "buffer"
    # unlisted peer: rapid series → always dispatch, zero state footprint
    for i in range(5):
        assert d.note("UNKNOWN", "UNKNOWN", f"f{i}", msg_id=f"u{i}") == "dispatch"
    data = json.loads(
        (tmp_path / "bridge" / "state" / "a2a_digest_states.json").read_text("utf-8")
    )
    assert "UNKNOWN" not in data
    assert len(_inbox_files(tmp_path / "bridge")) == 0


def test_allowlist_unset_coalesces_everyone(tmp_path):
    d = A2aDigest(_bridge(tmp_path))
    assert d.allowlist == frozenset()
    assert d.note("ANY", "ANY", "m1") == "dispatch"
    assert d.note("ANY", "ANY", "m2") == "buffer"


# ── legacy migration (pre-P3 core state + crash-safe pending) ────────


def test_legacy_core_state_adopted_on_first_load(tmp_path):
    d = _bridge(tmp_path)
    # the pre-P3 core's state file at the bridge_dir root (old schema)
    (d / "a2a_digest_states.json").write_text(
        json.dumps({"P1": {
            "state": "digesting",
            "buffer": [{"ts": time.time() - 2, "sender": "P1", "text": "alt"}],
            "last_inbound_ts": time.time() - 5,
            "digest_until": time.time() - 1,
            "cooldown_until": 0.0,
            "bridge": "a2a", "chat_type": "direct",
        }}),
        encoding="utf-8",
    )
    e = A2aDigest(d)
    st = e.state("P1")
    assert st["state"] == "digesting"
    assert st["buffer"][0]["text"] == "alt"
    # both ts keys mirrored; legacy provenance keys preserved
    assert st["last_msg_ts"] == pytest.approx(st["last_inbound_ts"])
    assert st["bridge"] == "a2a"
    # the adopted window flushes as a bundle containing the old message
    assert e.note("P1", "P1", "neu", msg_id="n1") == "flush"
    msg = json.loads(_inbox_files(d)[0].read_text("utf-8"))
    assert "[a2a digest: 2 messages from P1]" in msg["text"]
    assert "alt" in msg["text"] and "neu" in msg["text"]
    # the legacy file itself is left untouched (read-only adoption)
    assert (d / "a2a_digest_states.json").exists()


def test_legacy_pending_bundles_recovered(tmp_path):
    d = _bridge(tmp_path)
    (d / "a2a_pending_bundles.json").write_text(
        json.dumps({"bundles": [
            {"id": "a2ab_deadbeef", "peer": "P9", "text": "recovered bundle",
             "bridge": "a2a", "chat_type": "direct", "ts": 1700000000.0},
        ]}),
        encoding="utf-8",
    )
    e = A2aDigest(d)
    bundles = e.take_legacy_pending()
    assert len(bundles) == 1
    assert bundles[0]["peer"] == "P9"
    assert bundles[0]["text"] == "recovered bundle"
    # file handed over (renamed) — the tombstone keeps the entries until
    # their re-write is confirmed: a second take RESUMES from it …
    assert (d / "a2a_pending_bundles.json.recovered").exists()
    assert not (d / "a2a_pending_bundles.json").exists()
    assert [b["id"] for b in e.take_legacy_pending()] == ["a2ab_deadbeef"]
    # … and once the wrapper rewrote the entry, the take returns nothing
    # and retires the tombstone
    assert e.write_legacy_bundle(bundles[0]) is not None
    assert e.take_legacy_pending() == []
    assert not (d / "a2a_pending_bundles.json.recovered").exists()


def test_legacy_pending_bare_list_shape_accepted(tmp_path):
    d = _bridge(tmp_path)
    (d / "a2a_pending_bundles.json").write_text(
        json.dumps([{"id": "a2ab_1", "peer": "PX", "text": "t"}]),
        encoding="utf-8",
    )
    e = A2aDigest(d)
    assert e.take_legacy_pending()[0]["peer"] == "PX"


def test_recovered_legacy_bundle_is_rewritten_as_inbox_file(tmp_path):
    """write_legacy_bundle turns one recovered pending entry into an
    ordinary bundle inbox file with a STABLE recovered id (a re-delivery
    of an already-dispatched bundle collides with the core ledger)."""
    d = _bridge(tmp_path)
    e = A2aDigest(d)
    entry = {"id": "a2ab_deadbeef", "peer": "P9", "text": "[a2a digest: 1 messages from P9]\n[10:00] [P9] hi"}
    p = e.write_legacy_bundle(entry)
    assert p is not None and p.exists()
    msg = json.loads(p.read_text("utf-8"))
    assert msg["id"] == "a2a_digest_recovered_a2ab_deadbeef"
    assert msg["sender"] == "P9"
    assert msg["metadata"]["a2a_digest"] is True
    assert msg["metadata"]["a2a_digest_recovered"] is True
    assert msg["metadata"]["dedupe_key"] == msg["id"]
    # id-less entry → deterministic text hash id (same scheme as live flush)
    p2 = e.write_legacy_bundle({"peer": "PX", "text": "[a2a digest: t]"})
    assert json.loads(p2.read_text("utf-8"))["id"].startswith("a2a_digest_")
    # junk entries are skipped
    assert e.write_legacy_bundle({"peer": "", "text": "x"}) is None
    assert e.write_legacy_bundle({"peer": "P", "text": ""}) is None


def test_no_legacy_files_no_problem(tmp_path):
    e = A2aDigest(_bridge(tmp_path))
    assert e.take_legacy_pending() == []
    assert e.state("P1")["state"] == "active"


# ── release findings: disposition, save failure, recovery, ids ────────


def test_save_failure_dispatches_instead_of_acking(tmp_path, monkeypatch):
    """A failed state persist must not produce an ack: the wrapper would
    acknowledge a request that never persisted — a restart loses it.
    Instead the entry is delivered standalone (at-least-once wins over
    coalescing) and the in-memory entry is dropped."""
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1")
    monkeypatch.setattr(d, "_save", lambda: False)
    assert d.note("P1", "P1", "m2") == "dispatch"
    st = d.state("P1")
    assert [e["text"] for e in st["buffer"]] == []  # entry not left behind


def test_bundle_flush_suppresses_standalone_retry(tmp_path):
    """Ack retries after a bundle flush: the request id rode the bundle —
    a retry must never re-dispatch the same content standalone (the core
    would deliver it twice: once in the bundle, once as a single)."""
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="req1")
    assert d.note("P1", "P1", "m2", msg_id="req2") == "buffer"
    d.state("P1")["digest_until"] = time.time() - 1
    assert d.note("P1", "P1", "m3", msg_id="req3") == "flush"
    # the ack of req2 was lost — the wrapper retries it after the flush
    assert d.note("P1", "P1", "m2", msg_id="req2") == "buffer"
    # nothing new written: the bundle is the only inbox file so far
    assert len(_inbox_files(tmp_path / "bridge")) == 1


def test_burst_cap_one_flushes_on_window_open(tmp_path, monkeypatch):
    """A2A_BURST_CAP=1: the window-opening entry already meets the cap —
    flush immediately instead of waiting for the next request or timer."""
    monkeypatch.setenv("A2A_BURST_CAP", "1")
    d = A2aDigest(_bridge(tmp_path))
    assert d.note("P1", "P1", "m1") == "dispatch"
    assert d.note("P1", "P1", "m2") == "flush"
    st = d.state("P1")
    assert st["state"] == "active" and st["buffer"] == []


def test_bundle_id_differs_across_identical_text_series(tmp_path):
    """Two flushes whose rendered text is byte-identical but whose request
    ids/full timestamps differ get different bundle ids — the displayed
    HH:MM resolution alone could collide a later legitimate series into
    the core's dedupe ledger (dropped as dedupe_key_seen)."""
    d = A2aDigest(_bridge(tmp_path))
    base = {
        "state": "digesting",
        "last_msg_ts": 0.0, "last_inbound_ts": 0.0,
        "digest_until": 0.0, "cooldown_until": 0.0,
    }
    sf = tmp_path / "bridge" / "state" / "a2a_digest_states.json"
    sf.parent.mkdir(parents=True, exist_ok=True)
    ts = [1700000000.0, 1700000001.0]  # same displayed HH:MM
    buf = [
        {"ts": ts[0], "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": ts[1], "sender": "P1", "text": "m3", "id": "r3"},
    ]
    sf.write_text(json.dumps({"P1": {**base, "buffer": buf}}), encoding="utf-8")
    e1 = A2aDigest(_bridge(tmp_path))
    e1.flush_due()
    first = json.loads(_inbox_files(tmp_path / "bridge")[0].read_text("utf-8"))
    buf2 = [
        {"ts": ts[0] + 0.5, "sender": "P1", "text": "m2", "id": "r9"},
        {"ts": ts[1] + 0.5, "sender": "P1", "text": "m3", "id": "r10"},
    ]
    sf.write_text(json.dumps({"P1": {**base, "buffer": buf2}}), encoding="utf-8")
    e2 = A2aDigest(_bridge(tmp_path))
    e2.flush_due()
    files = _inbox_files(tmp_path / "bridge")
    assert len(files) == 2  # the second series did NOT overwrite the first
    texts = [json.loads(p.read_text("utf-8")) for p in files]
    first_msg = [m for m in texts if m["id"] == first["id"]][0]
    other = [m for m in texts if m["id"] != first["id"]][0]
    assert first_msg["text"] == other["text"]  # identical display, distinct id
    assert other["id"] != first["id"]


def test_recovery_resumes_and_retires(tmp_path):
    """The renamed ``*.recovered`` file is the hand-over tombstone: takes
    resume from it until every entry was re-written (confirmed via the
    disposition ring) — a crash between rename and re-writes strands
    nothing — and the tombstone is retired once everything confirmed."""
    d = A2aDigest(_bridge(tmp_path))
    legacy = tmp_path / "bridge" / "a2a_pending_bundles.json"
    legacy.write_text(json.dumps({"bundles": [
        {"peer": "P1", "text": "b1", "id": "e1"},
        {"peer": "P2", "text": "b2", "id": "e2"},
    ]}), encoding="utf-8")
    got = d.take_legacy_pending()
    assert [e["id"] for e in got] == ["e1", "e2"]
    recovered = legacy.with_name("a2a_pending_bundles.json.recovered")
    assert recovered.exists()
    # wrapper crashes after the rename → the next take resumes from the tombstone
    got2 = d.take_legacy_pending()
    assert [e["id"] for e in got2] == ["e1", "e2"]
    # entry e1 is re-written and confirmed …
    assert d.write_legacy_bundle({"peer": "P1", "text": "b1", "id": "e1"}) is not None
    got3 = d.take_legacy_pending()
    assert [e["id"] for e in got3] == ["e2"]
    # … entry e2 follows → tombstone retired
    assert d.write_legacy_bundle({"peer": "P2", "text": "b2", "id": "e2"}) is not None
    assert d.take_legacy_pending() == []
    assert not recovered.exists()


# ── release findings round 3: provenance, tomb safety, namespace ─────


def test_recovery_skips_foreign_bridge_entries(tmp_path):
    """A recovered pending entry whose recorded bridge belongs to ANOTHER
    digest engine must not be rewritten by this one (wrong session and
    qualified sender). The owning engine handles it."""
    d = A2aDigest(_bridge(tmp_path), bridge="a2a")
    assert d.write_legacy_bundle(
        {"id": "e9", "peer": "P9", "text": "b", "bridge": "relay2"}) is None
    assert _inbox_files(tmp_path / "bridge") == []


def test_recovery_preserves_chat_type(tmp_path):
    d = A2aDigest(_bridge(tmp_path), bridge="a2a")
    p = d.write_legacy_bundle(
        {"id": "e8", "peer": "P8", "text": "b", "chat_type": "thread"})
    msg = json.loads(p.read_text("utf-8"))
    assert msg["chat"]["type"] == "thread"


def test_recovery_merges_tomb_and_main_before_retire(tmp_path):
    """A partial prior hand-over (main AND tombstone exist): the take must
    return the union — and the union must survive a crash BEFORE the
    re-writes, i.e. be persisted under the tombstone, not destroyed by a
    rename over it."""
    d = A2aDigest(_bridge(tmp_path))
    main_file = tmp_path / "bridge" / "a2a_pending_bundles.json"
    tomb = main_file.with_name("a2a_pending_bundles.json.recovered")
    main_file.write_text(json.dumps({"bundles": [
        {"id": "m1", "peer": "P1", "text": "b1"}]}), encoding="utf-8")
    tomb.write_text(json.dumps({"bundles": [
        {"id": "t1", "peer": "P2", "text": "b2"}]}), encoding="utf-8")
    got = d.take_legacy_pending()
    assert sorted(e["id"] for e in got) == ["m1", "t1"]
    assert not main_file.exists()           # hand-over complete
    assert tomb.exists()
    contents = json.loads(tomb.read_text("utf-8"))
    assert sorted(e["id"] for e in (contents["bundles"] if isinstance(contents, dict) else contents)) == ["m1", "t1"]
    # crash before the re-writes → next take still sees the union
    got2 = d.take_legacy_pending()
    assert sorted(e["id"] for e in got2) == ["m1", "t1"]


def test_state_file_namespaced_per_bridge(tmp_path):
    """Digest engines of DIFFERENT bridges never share one state file.
    The deployed default bridge keeps the canonical path (its live state
    must survive the sweep unchanged)."""
    e1 = A2aDigest(_bridge(tmp_path), bridge="a2a")
    assert e1._state_file().name == "a2a_digest_states.json"
    e2 = A2aDigest(_bridge(tmp_path), bridge="relay2")
    assert e2._state_file().name == "relay2_a2a_digest_states.json"
    assert e1._state_file() != e2._state_file()
    # isolation proof: a note on relay2 does not leak into the a2a file
    e2.note("P", "P", "x")
    assert e1._load() == {}


def test_retry_of_lost_buffered_request_redispatches(tmp_path):
    """A known id that is NO LONGER in the buffer must re-dispatch, not
    acknowledge-as-coalesced: its original inbox write may have failed,
    and an ack would lose it."""
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="r1")
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    d.state("P1")["buffer"].clear()  # buffered entry vanished (write failure)
    assert d.note("P1", "P1", "m2", msg_id="r2") == "dispatch"


# ── round 4: emissions ledger, chat_type honor, adoption stance ──────


def _state_snapshot(tmp_path, entries, bridge="P1", digesting=True):
    sf = tmp_path / "bridge" / "state" / "a2a_digest_states.json"
    sf.parent.mkdir(parents=True, exist_ok=True)
    st = {
        "state": "digesting" if digesting else "active",
        "buffer": entries,
        "last_msg_ts": entries[-1]["ts"] if entries else 0.0,
        "last_inbound_ts": entries[-1]["ts"] if entries else 0.0,
        "digest_until": 0.0 if entries else 0.0,
        "cooldown_until": 0.0,
        "chat_type": "thread",
    }
    sf.write_text(json.dumps({bridge: st}), encoding="utf-8")
    return sf


def test_crash_after_bundle_write_does_not_redeliver_old_content(tmp_path, monkeypatch):
    """Crash window: bundle file written, state reset NOT persisted. The
    restart reloads the stale digesting buffer — the emissions ledger
    (persisted BEFORE the bundle write) lets the engine drop exactly the
    already-emitted entries, so a fresh note can never re-embed them."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    _state_snapshot(tmp_path, entries=entries)
    e1 = A2aDigest(_bridge(tmp_path))
    monkeypatch.setattr(e1, "_save", lambda: False)  # state reset fails
    written = e1.flush_due()
    assert set(written) == {"P1"}
    first = json.loads(_inbox_files(tmp_path / "bridge")[0].read_text("utf-8"))
    # restart on the stale state: a new note must NOT embed the old content
    e2 = A2aDigest(_bridge(tmp_path))
    # the note reconciles first (old entries dropped, bundle re-written
    # under its deterministic id) — m4 then travels alone, possibly via an
    # immediate flush of the overdue recovered window
    assert e2.note("P1", "P1", "m4", msg_id="r4") in ("dispatch", "buffer", "flush")
    e2.flush_due()
    bundles = [json.loads(p.read_text("utf-8")) for p in _inbox_files(tmp_path / "bridge")]
    second = [m for m in bundles if m["id"] != first["id"]]
    assert second, "the follow-up bundle is missing"
    assert "m4" in second[0]["text"]
    assert "m2" not in second[0]["text"] and "m3" not in second[0]["text"]


def test_crash_before_bundle_write_recovers_from_ledger(tmp_path):
    """Ledger written, then the crash hit BEFORE the bundle file: the next
    run's reconcile re-writes the bundle from the ledger entries (the core
    dedupes an identical replay), and the stale buffer loses those entries."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    sf = _state_snapshot(tmp_path, entries=entries)
    from hermes_bridge_sdk.a2a_digest import _bundle_id, _bundle_id_basis
    d = A2aDigest(_bridge(tmp_path))
    rec = {"peer": "P1", "bundle_id": _bundle_id("P1", "x", _bundle_id_basis(entries)),
           "chat_type": "thread", "ts": 1700000002.0, "entries": entries}
    d._state_path.parent.mkdir(parents=True, exist_ok=True)
    write_private(d._emissions_path(), json.dumps([rec], ensure_ascii=False))
    assert d.flush_due() == {}       # reconcile drops the stale entries → nothing due
    f2 = _inbox_files(tmp_path / "bridge")
    assert len(f2) == 1              # recovered bundle from the ledger
    assert json.loads(f2[0].read_text("utf-8"))["metadata"]["dedupe_key"] == rec["bundle_id"]
    st = d.state("P1")
    assert st["buffer"] == []


def test_flush_honors_state_chat_type(tmp_path):
    """A digesting state that carries chat_type (legacy adoption) flushes
    with that chat type — a recovered group/thread buffer stays one."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    sf = _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    d.flush_due()
    msg = json.loads(_inbox_files(tmp_path / "bridge")[0].read_text("utf-8"))
    assert msg["chat"]["type"] == "thread"


def test_non_canonical_engine_does_not_adopt_legacy_state(tmp_path):
    """Pin (recovery-provenance stance): the legacy peer-keyed core state
    has no bridge attribution — a namespaced engine never adopts it; the
    canonical default bridge does."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    (tmp_path / "bridge" / "a2a_digest_states.json").parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / "bridge" / "a2a_digest_states.json").write_text(
        json.dumps({"P1": {**_legacy_state_shape(), "buffer": entries}}), encoding="utf-8")
    foreign = A2aDigest(_bridge(tmp_path), bridge="relay2")
    assert foreign._load() == {}


# ── round 5: ledger failure aborts publishing, disposition + ordering ─


def test_ledger_write_failure_aborts_flush_before_publish(tmp_path, monkeypatch):
    """A failed ledger write must stop the flush BEFORE the bundle is
    published: the entries stay queued and persist with the buffer —
    publishing without a recovery record recreates the redelivery window
    the ledger exists to close."""
    d = A2aDigest(_bridge(tmp_path))
    d.note("P1", "P1", "m1", msg_id="r1")
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    d.state("P1")["digest_until"] = time.time() - 1  # flush fires on entry

    def _no_disk(records):
        raise OSError("disk full")

    monkeypatch.setattr(d, "_write_emissions", _no_disk)
    verd = d.note("P1", "P1", "m3", msg_id="r3")
    assert verd == "buffer"          # publish blocked — nothing went out
    assert _inbox_files(tmp_path / "bridge") == []
    # the entries survive (queued) — a healthy engine flushes them later
    healthy = A2aDigest(_bridge(tmp_path))
    written = healthy.flush_due()
    assert set(written) == {"P1"}
    text = written["P1"]
    assert "m2" in text and "m3" in text


def test_reconcile_stamps_bundled_disposition(tmp_path):
    """After a recovery re-write the included request ids are suppressed as
    bundled: a retry may not re-dispatch them as a standalone second turn."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    from hermes_bridge_sdk.a2a_digest import _bundle_id, _bundle_id_basis
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    rec = {"peer": "P1", "bundle_id": _bundle_id("P1", "x", _bundle_id_basis(entries)),
           "chat_type": "direct", "ts": 1700000002.0, "entries": entries}
    d._state_path.parent.mkdir(parents=True, exist_ok=True)
    write_private(d._emissions_path(), json.dumps([rec], ensure_ascii=False))
    d._reconcile_emissions()
    # an ack retry of a recovered request may not re-dispatch standalone
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge")[0].read_text("utf-8").count('"text"') >= 1


def test_reconcile_retires_only_after_successful_persist(tmp_path, monkeypatch):
    """If the reconciled state cannot be persisted, the ledger records are
    NOT retired — a crash after premature retirement would leave the old
    buffer on disk without its recovery record (redelivery window)."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    rec = {"peer": "P1", "bundle_id": "bdg1", "chat_type": "direct",
           "ts": 1700000001.0, "entries": entries}
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    d._state_path.parent.mkdir(parents=True, exist_ok=True)
    write_private(d._emissions_path(), json.dumps([rec], ensure_ascii=False))
    monkeypatch.setattr(d, "_save", lambda: False)  # reconciled persist fails
    d._reconcile_emissions()
    ledger = json.loads(d._emissions_path().read_text("utf-8"))
    records = ledger.get("records", ledger) if isinstance(ledger, dict) else ledger
    assert [r.get("bundle_id") for r in records] == ["bdg1"]  # kept!
    # and the state on disk still carries the entries (unchanged source)
    assert d._load()["P1"]["buffer"][0]["id"] == "r2"


def test_adopted_peers_with_foreign_bridge_attr_are_skipped(tmp_path):
    """Defensive: if a legacy peer state ever carries a ``bridge`` field,
    a foreign value may not be adopted into this engine's session."""
    legacy = {
        "P1": {"state": "digesting", "buffer": [
            {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}],
            "last_msg_ts": 1700000000.0, "last_inbound_ts": 1700000000.0,
            "digest_until": 1700000003.0, "cooldown_until": 0.0,
            "bridge": "a2a"},
        "PX": {"state": "digesting", "buffer": [
            {"ts": 1700000000.0, "sender": "PX", "text": "mx", "id": "rx"}],
            "last_msg_ts": 1700000000.0, "last_inbound_ts": 1700000000.0,
            "digest_until": 1700000003.0, "cooldown_until": 0.0,
            "bridge": "relay2"},
    }
    (tmp_path / "bridge").mkdir(parents=True, exist_ok=True)
    (tmp_path / "bridge" / "a2a_digest_states.json").write_text(
        json.dumps(legacy), encoding="utf-8")
    d = A2aDigest(_bridge(tmp_path), bridge="a2a")
    data = d._load()
    assert list(data.keys()) == ["P1"]  # PX belongs to relay2 — skipped


# ── round 6: abort verdict, peer block, cap backstop, reset order ─────


def test_open_window_burst_after_ledger_failure_reports_buffer(tmp_path, monkeypatch):
    """Cap-1 burst on a freshly opened window with a failed ledger write:
    verdict `buffer`, no bundle file, entry still queued — the abort path
    must not phantom-report `flush` (wrapper would ack into nothing)."""
    monkeypatch.setenv("A2A_BURST_CAP", "1")
    d = A2aDigest(_bridge(tmp_path))
    assert d.note("P1", "P1", "m1", msg_id="r1") == "dispatch"

    def _no_disk(records):
        raise OSError("disk full")

    monkeypatch.setattr(d, "_write_emissions", _no_disk)
    verd = d.note("P1", "P1", "m2", msg_id="r2")
    assert verd == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert [e["text"] for e in d.state("P1")["buffer"]] == ["m2"]


def test_reconcile_save_failure_rolls_back_ram_and_keeps_ledger(tmp_path, monkeypatch):
    """Reconcile trimmed the RAM buffer but the persist failed: the trim
    must roll back (RAM == disk again) and the ledger records must stay —
    a second pass may otherwise retire records whose entries still sit in
    the on-disk buffer (round-4 gap)."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    rec = {"peer": "P1", "bundle_id": "bdg7", "chat_type": "direct",
           "ts": 1700000002.0, "entries": entries}
    d._state_path.parent.mkdir(parents=True, exist_ok=True)
    write_private(d._emissions_path(), json.dumps([rec], ensure_ascii=False))
    monkeypatch.setattr(d, "_save", lambda: False)  # reconciled persist fails
    d._reconcile_emissions()
    # RAM rolled back: the entries are back exactly as on disk
    assert [e["id"] for e in d.state("P1")["buffer"]] == ["r2", "r3"]
    # ledger NOT retired while the persist failed
    ledger = json.loads(d._emissions_path().read_text("utf-8"))
    records = ledger.get("records", ledger) if isinstance(ledger, dict) else ledger
    assert [r.get("bundle_id") for r in records] == ["bdg7"]


def test_unresolved_record_blocks_peer_buffering(tmp_path, monkeypatch):
    """While a peer carries an unresolved emission record, its fresh
    requests dispatch standalone and never join the stale window — no
    old+new mixing under a second bundle id."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    rec = {"peer": "P1", "bundle_id": "x1", "chat_type": "direct",
           "ts": 1700000001.0, "entries": entries}
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    d._state_path.parent.mkdir(parents=True, exist_ok=True)
    write_private(d._emissions_path(), json.dumps([rec], ensure_ascii=False))

    def _fail_bundle(self_peer, text, n, **kw):
        raise OSError("target down")

    monkeypatch.setattr(d, "_write_bundle_file", _fail_bundle)
    d.flush_due()                     # reconcile cannot resolve P1
    assert _inbox_files(tmp_path / "bridge") == []
    verd = d.note("P1", "P1", "m4", msg_id="r4")
    assert verd == "dispatch"         # standalone, never coalesced
    assert [e["id"] for e in d.state("P1")["buffer"]] == ["r2"]


def test_ledger_cap_stops_publishing_instead_of_trimming(tmp_path, monkeypatch):
    """The ledger cap is a backstop, not a trim of unresolved records: with
    the cap reached, publishing stops until reconciliation frees space."""
    import hermes_bridge_sdk.a2a_digest as m
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    rec = {"peer": "P1", "bundle_id": "x1", "chat_type": "direct",
           "ts": 1700000001.0, "entries": entries}
    # P1 carries a digesting state matching the record → the record stays
    # unresolved while its re-write fails (it occupies the ledger cap)
    _state_snapshot(tmp_path, entries=entries)
    (tmp_path / "bridge" / "state").mkdir(parents=True, exist_ok=True)
    (tmp_path / "bridge" / "state" / "a2a_digest_emissions.json").write_text(
        json.dumps({"records": [rec]}, ensure_ascii=False), encoding="utf-8")

    def _fail_for_foreign(self_peer, text, n, **kw):
        if self_peer == "P1":
            raise OSError("target down")
        return "ok"

    # P2 opens a window and bursts at the cap — publish must be blocked
    # while the P1 record is unresolved (records == cap).
    monkeypatch.setattr(m, "EMISSIONS_LIMIT", 1)
    monkeypatch.setenv("A2A_BURST_CAP", "1")  # the a2 note bursts at once
    d = A2aDigest(_bridge(tmp_path))
    monkeypatch.setattr(d, "_write_bundle_file", _fail_for_foreign)
    d.note("P2", "P2", "a1", msg_id="p1")  # P1 reconcile fails → ledger stays full
    verd = d.note("P2", "P2", "a2", msg_id="p2")
    assert verd == "buffer"           # cap backstop: publish stopped …
    assert _inbox_files(tmp_path / "bridge") == []
    # … and the queued entry is intact (a1 went standalone by design — a
    # fresh peer has no series history, a2 opens the burst window)
    assert [e["text"] for e in d.state("P2")["buffer"]] == ["a2"]


# ── round 7: retire-vs-stale, retry suppression, ledger fail-closed, no-dir ─


def _seed_record(d, rec):
    d._state_path.parent.mkdir(parents=True, exist_ok=True)
    write_private(d._emissions_path(), json.dumps(rec, ensure_ascii=False))


def test_stale_reset_retires_never_before_persist(tmp_path, monkeypatch):
    """After a published flush whose state reset failed to persist, the
    emission record stays across repeated reconcile passes — the already
    cleared RAM buffer must not make the record 'obsolete' while the disk
    buffer still carries the emitted entries. A restart then still sees
    both (state + record) and the recovery path works."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    _state_snapshot(tmp_path, entries=entries, digesting=True)
    d = A2aDigest(_bridge(tmp_path))
    monkeypatch.setattr(d, "_save", lambda: False)  # reset persists NEVER
    d.flush_due()                     # publishes, reset fails, record kept
    rec_ids = [r["bundle_id"] for r in d._read_emissions()]
    assert rec_ids  # record exists
    # same-session reconcile passes NEVER retire while the reset is stale
    d._reconcile_emissions()
    d._reconcile_emissions()
    assert [r["bundle_id"] for r in d._read_emissions()] == rec_ids
    # a fresh instance (stale set empty) COMPLETES the recovery: bundle
    # re-written under its deterministic id, entries trimmed + persisted,
    # record consumed — no new-id redelivery, nothing stranded
    d2 = A2aDigest(_bridge(tmp_path))
    d2._reconcile_emissions()
    assert d2._read_emissions() == []
    disk_state = json.load(open(tmp_path / "bridge" / "state" / "a2a_digest_states.json"))["P1"]
    assert disk_state["buffer"] == []


def test_blocked_peer_suppresses_bundled_and_queued_ids(tmp_path, monkeypatch):
    """A blocked peer dispatches only NEW requests: a retry of an id that
    rode a recovered bundle (or sits inside a still-unresolved record) is
    suppressed ('buffer'), never re-dispatched standalone."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    _state_snapshot(tmp_path, entries=entries, digesting=True)
    d = A2aDigest(_bridge(tmp_path))
    rec = [{"peer": "P1", "bundle_id": "x9", "chat_type": "direct",
            "ts": 1700000002.0, "entries": entries}]
    _seed_record(d, rec)

    def _fail_bundle(peer, text, n, **kw):
        raise OSError("target down")

    monkeypatch.setattr(d, "_write_bundle_file", _fail_bundle)
    d._reconcile_emissions()          # publish blocked → record stays queued
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"   # queued id
    assert d.note("P1","P1","m",msg_id="r_new") == "dispatch"  # NEW rides out
    # and an id that rode a RECOVERED bundle (ring) is suppressed likewise
    d._remember_bundled(entries)
    monkeypatch.setattr(d, "_write_bundle_file",
                        lambda *a, **kw: Path(tmp_path / "bridge" / "inbox" / "a2a" / "b.json"))
    d._reconcile_emissions()          # re-write succeeds → trim …
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"   # bundled id


def test_corrupt_ledger_is_fail_closed(tmp_path, monkeypatch):
    """A corrupt emissions ledger must not be overwritten by guessing:
    publish stays blocked (flush aborts) and the file bytes stay intact —
    manual repair, then the normal flow resumes."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    _state_snapshot(tmp_path, entries=entries, digesting=True)
    d = A2aDigest(_bridge(tmp_path))
    corrupted = '{ "records": [ { "peer": '  # broken json
    ep = d._emissions_path()
    ep.parent.mkdir(parents=True, exist_ok=True)
    ep.write_text(corrupted, encoding="utf-8")
    verd = d.note("P1", "P1", "m2", msg_id="r2")
    assert verd == "buffer"           # publish blocked — nothing went out
    assert ep.read_text("utf-8") == corrupted   # bytes untouched
    assert _inbox_files(tmp_path / "bridge") == []




# ── round 9: api strictness, schema fail-closed, stale retry, tombstone ──


def test_engine_requires_bridge_dir():
    """The engine is useless without a persisted home — a no-dir instance
    would ack buffered traffic it can never recover. The constructor takes
    the bridge dir as a REQUIRED positional."""
    import pytest
    with pytest.raises(TypeError):
        A2aDigest()  # type: ignore[call-arg]


def _corrupt_ledger_case(tmp_path, content, monkeypatch):
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    ep = d._emissions_path()
    ep.parent.mkdir(parents=True, exist_ok=True)
    ep.write_bytes(content)
    before = ep.read_bytes()
    verd = d.note("P1", "P1", "m2", msg_id="r2")
    assert verd == "buffer"                      # nothing published
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_bytes() == before             # bytes preserved


def test_emissions_schema_mismatch_is_fail_closed(tmp_path):
    """Valid JSON with a WRONG schema (dict instead of list) is corrupt:
    publish stays blocked and the bytes survive."""
    _corrupt_ledger_case(
        tmp_path, b'{"records": {"peer": "P"}}', None)


def test_emissions_null_payload_is_fail_closed(tmp_path):
    """A JSON null is corrupt, not empty."""
    _corrupt_ledger_case(tmp_path, b'null', None)


def test_emissions_bad_utf8_is_fail_closed(tmp_path):
    """Invalid UTF-8 in the ledger must not crash ingestion: fail-closed
    read, publish blocked, bytes preserved."""
    _corrupt_ledger_case(tmp_path, b"\xff\xfe{", None)


def test_stale_reset_retries_on_periodic_pass(tmp_path, monkeypatch):
    """A lost reset persist heals WITHOUT new traffic: the periodic
    flush_due pass retries the state persist; once it lands the record
    retires in the same pass (the emitted entries stay recoverable until
    then)."""
    entries = [
        {"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"},
        {"ts": 1700000001.0, "sender": "P1", "text": "m3", "id": "r3"},
    ]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    monkeypatch.setattr(d, "_save", lambda: False)  # reset persist fails
    d.flush_due()                        # publishes; reset stays un-persisted
    rec = [r["bundle_id"] for r in d._read_emissions()]
    assert rec
    monkeypatch.undo()                   # disk heals (real _save clears stale)
    d.flush_due()
    assert d._read_emissions() == []     # retired in the SAME healthy pass
    disk = json.load(open(tmp_path / "bridge" / "state" / "a2a_digest_states.json"))["P1"]
    assert disk["buffer"] == []


def test_corrupt_tombstone_is_never_retired(tmp_path):
    """A corrupt recovery tombstone is data, not an empty list — it stays
    on disk unchanged and is never retired by a take pass."""
    d = A2aDigest(_bridge(tmp_path))
    main = d._bridge_dir / "a2a_pending_bundles.json"
    tomb = main.with_name("a2a_pending_bundles.json.recovered")
    tomb.write_text("{ bundles: [ { broken", encoding="utf-8")
    d.take_legacy_pending()
    assert tomb.exists()
    assert tomb.read_text("utf-8") == "{ bundles: [ { broken"


def test_recovery_progress_outlives_the_ring(tmp_path):
    """Recovery with more entries than the disposition ring holds must
    still FINISH: progress persists in the tombstone ("recovered"), not
    in the bounded ring — with 300 entries, exactly 300 takes complete."""
    import time as _t
    entries = [
        {"id": f"r{i:04d}", "ts": 1700000000.0 + i, "peer": "P1",
         "chat_type": "thread", "text": f"m{i}"}
        for i in range(300)
    ]
    d = A2aDigest(_bridge(tmp_path))
    main = d._bridge_dir / "a2a_pending_bundles.json"
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": entries}, ensure_ascii=False))
    passes = 0
    while True:
        got = d.take_legacy_pending()   # the wrapper's real loop:
        passes += 1                     # write → stamp → retake
        assert passes <= 6              # monotonic progress, never churns
        for entry in got:
            d.write_legacy_bundle(entry)   # stamps the tombstone progress
        if not got:
            break
    assert not (main.with_name(main.name + ".recovered")).exists() and not main.exists()


# ── round 10: constructor strictness, deeper schema fail-closed, merge ────


def test_engine_rejects_missing_bridge_dir():
    """A no-dir engine acks traffic it can never recover — None/empty is a
    constructor error, not a silent fallback."""
    import pytest
    with pytest.raises(ValueError):
        A2aDigest(None)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        A2aDigest("")  # type: ignore[arg-type]


def test_emissions_non_dict_record_is_fail_closed(tmp_path):
    """A records LIST holding a non-dict entry is corrupt, not filterable:
    guessing would drop the ledger's real entries (overwrite on append)."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    ep = d._emissions_path()
    ep.parent.mkdir(parents=True, exist_ok=True)
    ep.write_text('{"records": ["unknown-data"]}', encoding="utf-8")
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_text("utf-8") == '{"records": ["unknown-data"]}'


def test_tombstone_non_dict_bundle_is_fail_safe(tmp_path):
    """A tombstone whose bundles list holds a non-dict entry is corrupt:
    it is kept and never retired, never silently emptied."""
    d = A2aDigest(_bridge(tmp_path))
    tomb = (d._bridge_dir / "a2a_pending_bundles.json").with_name(
        "a2a_pending_bundles.json.recovered")
    tomb.parent.mkdir(parents=True, exist_ok=True)
    tomb.write_text('{"bundles": ["unknown-data"]}', encoding="utf-8")
    d.take_legacy_pending()
    assert tomb.exists()
    assert tomb.read_text("utf-8") == '{"bundles": ["unknown-data"]}'


def test_merge_preserves_tombstone_progress(tmp_path):
    """Merging a fresh main file into a tombstone must carry the durable
    recovered progress over — previously it reset to [] and re-delivered
    already-confirmed entries (301 for the price of 1)."""
    confirmed = [
        {"id": f"r{i:04d}", "ts": 1700000000.0 + i, "peer": "P1",
         "chat_type": "thread", "text": f"m{i}"}
        for i in range(3)
    ]
    fresh = [{"id": "r9001", "ts": 1700000010.0, "peer": "P1",
              "chat_type": "thread", "text": "new"}]
    d = A2aDigest(_bridge(tmp_path))
    main = d._bridge_dir / "a2a_pending_bundles.json"
    tomb = main.with_name(main.name + ".recovered")
    tomb.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps(
        {"bundles": confirmed, "recovered": [b["id"] for b in confirmed]},
        ensure_ascii=False))
    write_private(main, json.dumps({"bundles": fresh}, ensure_ascii=False))
    got = d.take_legacy_pending()                 # merge pass
    ids = [str(b.get("id")) for b in got]
    assert ids == ["r9001"], ids                  # confirmed entries stay gone
    for b in got:
        d.write_legacy_bundle(b)
    assert d.take_legacy_pending() == []          # fully done
    assert not main.exists() and not tomb.exists()


def test_corrupt_tomb_blocks_merge_and_keeps_sources(tmp_path):
    """Main + corrupt tombstone: take neither merges (would overwrite the
    corrupt data), renames nor unlinks — sources stay verbatim and the
    main entries re-offer on the next take (core dedupes)."""
    d = A2aDigest(_bridge(tmp_path))
    main = d._bridge_dir / "a2a_pending_bundles.json"
    tomb = main.with_name(main.name + ".recovered")
    tomb.parent.mkdir(parents=True, exist_ok=True)
    tomb.write_text("{ bundles: [ { broken", encoding="utf-8")
    fresh = [{"id": "r9002", "ts": 1700000011.0, "peer": "P1",
              "chat_type": "thread", "text": "fresh"}]
    write_private(main, json.dumps({"bundles": fresh}, ensure_ascii=False))
    main_bytes = main.read_bytes()
    tomb_bytes = tomb.read_bytes()
    got = d.take_legacy_pending()
    assert [str(b.get("id")) for b in got] == ["r9002"]   # main still offered
    assert main.read_bytes() == main_bytes                # NOT renamed/unlinked
    assert tomb.read_bytes() == tomb_bytes                # corrupt data kept
    assert d.take_legacy_pending()[0]["id"] == "r9002"    # re-offers on retry


def test_idless_recovery_entry_completes(tmp_path):
    """Legacy entries WITHOUT an id get a stable synthetic identity:
    write→stamp→retake retires the tombstone after ONE delivery instead
    of re-offering the same entry forever."""
    d = A2aDigest(_bridge(tmp_path))
    main = d._bridge_dir / "a2a_pending_bundles.json"
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"ts": 1700000012.0, "peer": "P1", "chat_type": "thread",
         "text": "no id here"}]}, ensure_ascii=False))
    got = d.take_legacy_pending()
    assert len(got) == 1
    for b in got:
        d.write_legacy_bundle(b)
    assert d.take_legacy_pending() == []
    tomb = main.with_name(main.name + ".recovered")
    assert not main.exists() and not tomb.exists()


def test_emissions_nested_schema_fail_closed(tmp_path):
    """A record whose ENTRIES list holds a non-dict is corrupt end-to-end:
    reconcile must not filter it into an 'obsolete' retire — fail closed,
    bytes preserved, publish blocked."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    ep = d._emissions_path()
    ep.parent.mkdir(parents=True, exist_ok=True)
    raw = '{"records": [{"peer": "P1", "ts": 1, "entries": [17]}]}'
    ep.write_text(raw, encoding="utf-8")
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_text("utf-8") == raw


def test_emissions_record_field_validation_fail_closed(tmp_path):
    """A record without the fields recovery needs (peer) is corrupt, not
    'obsolete' — fail closed, bytes preserved, publish blocked."""
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    ep = d._emissions_path()
    ep.parent.mkdir(parents=True, exist_ok=True)
    raw = '{"records": [{"ts": 1, "entries": [{"id": "x", "sender": "P1", "text": "m2", "ts": 1.0}]}]}'
    ep.write_text(raw, encoding="utf-8")
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_text("utf-8") == raw


# ── engine ledger: bundle-id validation (E3) ─────────────────────────


def _record(**over):
    """One schema-valid emissions record whose entries match a reloaded
    digesting buffer of P1."""
    record = {
        "peer": "P1", "bundle_id": "a2a_digest_rec01", "chat_type": "thread",
        "ts": 1.0,
        "entries": [{"id": "r2", "sender": "P1", "text": "m2",
                     "ts": 1700000000.0}],
    }
    record.update(over)
    for key, value in list(record.items()):
        if value is _DROP:
            del record[key]
    return record


class _Drop:
    """Sentinel: drop the field instead of writing ``None``."""


_DROP = _Drop()


def _write_ledger(tmp_path, record) -> tuple:
    entries = [{"ts": 1700000000.0, "sender": "P1", "text": "m2", "id": "r2"}]
    _state_snapshot(tmp_path, entries=entries)
    d = A2aDigest(_bridge(tmp_path))
    ep = d._emissions_path()
    ep.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps({"records": [record]})
    ep.write_text(raw, encoding="utf-8")
    return d, ep, raw


def test_emissions_record_without_bundle_id_is_fail_closed(tmp_path):
    """A record without ``bundle_id`` can never be re-published under its
    original id — the ledger is corrupt: bytes preserved, publishing blocked,
    never an overwrite that silently drops the unresolved content."""
    d, ep, raw = _write_ledger(tmp_path, _record(bundle_id=_DROP))
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_text("utf-8") == raw


@pytest.mark.parametrize("bundle_id", ["", "   ", 17, None, ["a2a_digest_x"]])
def test_emissions_bundle_id_must_be_a_non_empty_string(tmp_path, bundle_id):
    d, ep, raw = _write_ledger(tmp_path, _record(bundle_id=bundle_id))
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_text("utf-8") == raw


@pytest.mark.parametrize("chat_type", [17, None, ["direct"]])
def test_emissions_chat_type_wrong_type_is_fail_closed(tmp_path, chat_type):
    """``chat_type`` is optional (absent reads as ``direct``) but a present
    non-string is a schema violation like every other consumed field."""
    d, ep, raw = _write_ledger(tmp_path, _record(chat_type=chat_type))
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    assert _inbox_files(tmp_path / "bridge") == []
    assert ep.read_text("utf-8") == raw


def test_emissions_missing_chat_type_recovers_as_direct(tmp_path):
    """An absent ``chat_type`` is legal: the recovery re-publishes the bundle
    as a direct turn and retires the record — not corrupt, not re-delivered."""
    d, _ep, _raw = _write_ledger(tmp_path, _record(chat_type=_DROP))
    assert d.note("P1", "P1", "m2", msg_id="r2") == "buffer"
    files = _inbox_files(tmp_path / "bridge")
    assert len(files) == 1
    assert json.loads(files[0].read_text("utf-8"))["chat"]["type"] == "direct"
    assert d._read_emissions() == []


# ── engine recovery: per-entry identities, restartable merge (E7) ────


def _pending_docs(engine):
    main = engine._bridge_dir / "a2a_pending_bundles.json"
    return main, main.with_name("a2a_pending_bundles.json.recovered")


def _fail_unlink_for(path, monkeypatch):
    """Inject the crash boundary: unlinking exactly ``path`` fails like an
    interrupted process would, every other unlink keeps working."""
    real = Path.unlink

    def _unlink(self, *args, **kwargs):
        if self == path:
            raise OSError("injected unlink failure")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", _unlink)


def test_main_only_merge_writes_dict_tombstone_with_head(tmp_path):
    """The hand-over is one atomic dict-form tombstone carrying the merged
    bundles with their per-entry ids, the empty progress, the absorbed-main
    markers and the head record; main is unlinked afterwards."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    bundles = [{"peer": "P1", "text": "b1"},
               {"peer": "P2", "text": "b2", "id": "explicit2"}]
    write_private(main, json.dumps({"bundles": bundles}, ensure_ascii=False))
    got = d.take_legacy_pending()
    stamped = _syn_identity("main", 1, bundles[0])
    assert [e["id"] for e in got] == [stamped, "explicit2"]
    assert not main.exists()
    doc = json.loads(tomb.read_text("utf-8"))
    assert [b["id"] for b in doc["bundles"]] == [stamped, "explicit2"]
    assert doc["recovered"] == []
    assert doc["absorbed_main"] == [stamped, "explicit2"]
    assert doc["main_head"] == {"count": 2, "digest": _head_digest(bundles)}


def test_crash_between_tombstone_write_and_main_unlink_converges(tmp_path, monkeypatch):
    """Row: tombstone write → main unlink. The unlink fails: both sources stay,
    the pair is the single source of truth and the retry re-writes the SAME
    tombstone (idempotent) without offering anything twice."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"id": "m1", "peer": "P1", "text": "b1"},
        {"id": "m2", "peer": "P2", "text": "b2"},
    ]}, ensure_ascii=False))
    _fail_unlink_for(main, monkeypatch)
    first = d.take_legacy_pending()
    assert sorted(e["id"] for e in first) == ["m1", "m2"]
    assert main.exists() and tomb.exists()
    merged_bytes = tomb.read_bytes()
    again = d.take_legacy_pending()                     # restart after the crash
    assert sorted(e["id"] for e in again) == ["m1", "m2"]
    assert tomb.read_bytes() == merged_bytes            # same content, same ids
    monkeypatch.undo()
    assert sorted(e["id"] for e in d.take_legacy_pending()) == ["m1", "m2"]
    assert not main.exists()                            # unlink finally lands
    for entry in again:
        assert d.write_legacy_bundle(entry) is not None
    assert d.take_legacy_pending() == []
    assert not tomb.exists()


def test_repeated_crash_across_merge_runs_converges(tmp_path, monkeypatch):
    """Repeated crash rows: every restart re-derives from (main, tombstone)
    alone — a delivered entry never re-offers, the open one does."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"id": "a", "peer": "P1", "text": "one"},
        {"id": "b", "peer": "P1", "text": "two"},
    ]}, ensure_ascii=False))
    _fail_unlink_for(main, monkeypatch)
    got = d.take_legacy_pending()
    assert [e["id"] for e in got] == ["a", "b"]
    assert d.write_legacy_bundle(got[0]) is not None    # "a" delivered and marked
    got2 = d.take_legacy_pending()                      # second crash before convergence
    assert [e["id"] for e in got2] == ["b"]
    assert main.exists()
    monkeypatch.undo()
    got3 = d.take_legacy_pending()
    assert [e["id"] for e in got3] == ["b"]
    assert not main.exists()
    assert d.write_legacy_bundle(got3[0]) is not None
    assert d.take_legacy_pending() == []
    assert not tomb.exists()


def test_appended_main_entries_join_after_the_recorded_head(tmp_path, monkeypatch):
    """Main growth is append-only: the recomputed head digest must still match
    the recorded one, absorbed ids keep skipping and only the appended bundles
    join with their own stamped ids."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    head = [{"id": "h1", "peer": "P1", "text": "head"}]
    write_private(main, json.dumps({"bundles": head}, ensure_ascii=False))
    _fail_unlink_for(main, monkeypatch)
    assert [e["id"] for e in d.take_legacy_pending()] == ["h1"]
    grown = {"peer": "P2", "text": "grown"}
    write_private(main, json.dumps({"bundles": head + [grown]}, ensure_ascii=False))
    got = d.take_legacy_pending()
    assert [e["id"] for e in got] == ["h1", _syn_identity("main", 2, grown)]
    monkeypatch.undo()
    assert [e["id"] for e in d.take_legacy_pending()] == [
        "h1", _syn_identity("main", 2, grown)]
    assert not main.exists()
    doc = json.loads(tomb.read_text("utf-8"))
    assert doc["main_head"]["count"] == 2
    assert doc["absorbed_main"] == ["h1", _syn_identity("main", 2, grown)]


def test_changed_main_head_is_refused_fail_closed(tmp_path, monkeypatch):
    """A changed head (in-place edit of an absorbed entry) could silently turn
    an absorbed ordinal into different content: the merge is refused, nothing
    is written, stamped or unlinked."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    original = [{"id": "h1", "peer": "P1", "text": "head"},
                {"id": "h2", "peer": "P1", "text": "tail"}]
    write_private(main, json.dumps({"bundles": original}, ensure_ascii=False))
    _fail_unlink_for(main, monkeypatch)
    assert [e["id"] for e in d.take_legacy_pending()] == ["h1", "h2"]
    tomb_bytes = tomb.read_bytes()
    write_private(main, json.dumps({"bundles": [
        {"id": "h1", "peer": "P1", "text": "CHANGED"}, original[1],
    ]}, ensure_ascii=False))
    main_bytes = main.read_bytes()
    got = d.take_legacy_pending()
    assert [e["id"] for e in got] == ["h1", "h2"]   # offered from the tombstone
    assert main.read_bytes() == main_bytes         # refused: not unlinked
    assert tomb.read_bytes() == tomb_bytes         # refused: not rewritten
    assert _inbox_files(tmp_path / "bridge") == []


def test_shrunk_main_head_is_refused_fail_closed(tmp_path, monkeypatch):
    """A shrunk main file drops absorbed entries — refused fail-closed, the
    sources stay byte-identical and the tombstone keeps offering."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"id": "h1", "peer": "P1", "text": "head"},
        {"id": "h2", "peer": "P1", "text": "tail"},
    ]}, ensure_ascii=False))
    _fail_unlink_for(main, monkeypatch)
    d.take_legacy_pending()
    tomb_bytes = tomb.read_bytes()
    write_private(main, json.dumps({"bundles": [
        {"id": "h1", "peer": "P1", "text": "head"}]}, ensure_ascii=False))
    main_bytes = main.read_bytes()
    assert [e["id"] for e in d.take_legacy_pending()] == ["h1", "h2"]
    assert main.read_bytes() == main_bytes and tomb.read_bytes() == tomb_bytes


def test_tombstone_entry_edited_in_place_blocks_recovery(tmp_path):
    """A stamped synthetic id that no longer describes its entry means the
    data changed under the engine: the tombstone is corrupt, nothing is
    offered, nothing is rewritten or retired."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"peer": "P1", "text": "original"}]}, ensure_ascii=False))
    assert len(d.take_legacy_pending()) == 1
    doc = json.loads(tomb.read_text("utf-8"))
    doc["bundles"][0]["text"] = "tampered"
    tomb.write_text(json.dumps(doc), encoding="utf-8")
    tampered = tomb.read_bytes()
    assert d.take_legacy_pending() == []
    assert tomb.read_bytes() == tampered


def test_identical_idless_twins_recover_as_two_deliveries(tmp_path):
    """Two id-less entries with identical content at different ordinals are
    TWO occurrences: distinct identities, distinct inbox ids, two deliveries —
    never one collapsed content hash."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    twin = {"peer": "P1", "text": "same content"}
    write_private(main, json.dumps(
        {"bundles": [dict(twin), dict(twin)]}, ensure_ascii=False))
    got = d.take_legacy_pending()
    assert len(got) == 2
    assert got[0]["id"] != got[1]["id"]
    for entry in got:
        assert d.write_legacy_bundle(entry) is not None
    files = _inbox_files(tmp_path / "bridge")
    assert len(files) == 2
    assert len({json.loads(p.read_text("utf-8"))["id"] for p in files}) == 2
    assert d.take_legacy_pending() == []
    assert not main.exists() and not tomb.exists()


def test_retire_unlink_failure_retries_on_the_next_take(tmp_path, monkeypatch):
    """Row: progress persisted → retire. The unlink fails, so the tombstone is
    kept; the next take finds every identity confirmed and retires it."""
    d = A2aDigest(_bridge(tmp_path))
    _main, tomb = _pending_docs(d)
    tomb.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps(
        {"bundles": [{"id": "t1", "peer": "P1", "text": "b"}],
         "recovered": ["t1"]}, ensure_ascii=False))
    _fail_unlink_for(tomb, monkeypatch)
    assert d.take_legacy_pending() == []         # confirmed → retire attempted
    assert tomb.exists()                          # unlink failed → kept
    monkeypatch.undo()
    assert d.take_legacy_pending() == []
    assert not tomb.exists()


def test_corrupt_main_keeps_sources_and_offers_tombstone(tmp_path):
    """Row: legacy main corrupt. The valid tombstone's unconfirmed entry still
    re-offers with its read-time identity; neither source is rewritten,
    stamped, renamed or unlinked."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps(
        {"bundles": [{"id": "t1", "peer": "P1", "text": "b"}]},
        ensure_ascii=False))
    main.write_text("{ bundles: [ { broken", encoding="utf-8")
    main_bytes, tomb_bytes = main.read_bytes(), tomb.read_bytes()
    assert [e["id"] for e in d.take_legacy_pending()] == ["t1"]
    assert main.read_bytes() == main_bytes
    assert tomb.read_bytes() == tomb_bytes


def test_bare_list_tombstone_carries_no_progress(tmp_path):
    """A bare list IS a possible tombstone (a renamed legacy main file): it
    carries no progress, so its entries stay unconfirmed until each re-write
    is confirmed."""
    d = A2aDigest(_bridge(tmp_path))
    _main, tomb = _pending_docs(d)
    tomb.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps([{"id": "t1", "peer": "P1", "text": "b"}]))
    got = d.take_legacy_pending()
    assert [e["id"] for e in got] == ["t1"]
    assert tomb.exists()
    assert d.write_legacy_bundle(got[0]) is not None
    assert d.take_legacy_pending() == []
    assert not tomb.exists()


# ── engine recovery: legacy progress migration (E8) ──────────────────


def test_legacy_progress_golden_values_pin_the_stock_algorithm():
    """Golden values pinned from the stock algorithm: UTF-8, trailing
    separator always present, ``str(...).strip()`` normalization, ``a2a_digest_``
    prefix and 12-hex truncation; an empty peer or text derives nothing."""
    assert _legacy_progress_id("P1", "hello world") == "a2a_digest_c9d45d67f900"
    assert _legacy_progress_id("P1", "twin") == "a2a_digest_85d9e4b6c1a1"
    assert _legacy_progress_id(" P1 ", " hi ") == "a2a_digest_4640c10ec322"
    assert _legacy_progress_id(" P1 ", " hi ") == _legacy_progress_id("P1", "hi")
    assert _legacy_progress_id("P1", "") == ""
    assert _legacy_progress_id("P1", "   ") == ""
    assert _legacy_progress_id("", "x") == ""
    assert _legacy_progress_id(None, None) == ""


def test_legacy_progress_single_match_is_migrated_and_retired(tmp_path):
    """A single-match deprecated hash id converts to the entry's per-entry id:
    the entry counts as confirmed, the take retires the tombstone and the
    content is NOT re-delivered."""
    d = A2aDigest(_bridge(tmp_path))
    _main, tomb = _pending_docs(d)
    tomb.parent.mkdir(parents=True, exist_ok=True)
    bundle = {"id": "known", "peer": "P1", "text": "hello world"}
    write_private(tomb, json.dumps(
        {"bundles": [bundle], "recovered": [
            _legacy_progress_id("P1", "hello world")]}, ensure_ascii=False))
    assert d.take_legacy_pending() == []
    assert not tomb.exists()                     # confirmed → retired
    assert _inbox_files(tmp_path / "bridge") == []


def test_legacy_progress_migration_survives_restart(tmp_path):
    """The migration rides one atomic tombstone write: a restart reads the
    migrated per-entry id back from the tombstone — the confirmed entry stays
    suppressed, the open one keeps offering."""
    d = A2aDigest(_bridge(tmp_path))
    _main, tomb = _pending_docs(d)
    tomb.parent.mkdir(parents=True, exist_ok=True)
    delivered = {"id": "delivered", "peer": "P1", "text": "hello world"}
    open_entry = {"id": "open", "peer": "P2", "text": "still owed"}
    write_private(tomb, json.dumps(
        {"bundles": [delivered, open_entry],
         "recovered": [_legacy_progress_id("P1", "hello world")]},
        ensure_ascii=False))
    assert [e["id"] for e in d.take_legacy_pending()] == ["open"]
    doc = json.loads(tomb.read_text("utf-8"))
    assert doc["recovered"] == ["delivered"]     # migrated 1:1 onto the entry
    restarted = A2aDigest(_bridge(tmp_path))
    assert [e["id"] for e in restarted.take_legacy_pending()] == ["open"]


def test_legacy_progress_twin_match_is_refused(tmp_path):
    """A deprecated hash shared by two identical entries cannot be attributed:
    the migration refuses it, both twins stay unconfirmed and both re-offer
    (an honest re-delivery, never a guess about which twin was recovered)."""
    d = A2aDigest(_bridge(tmp_path))
    _main, tomb = _pending_docs(d)
    tomb.parent.mkdir(parents=True, exist_ok=True)
    twin = {"peer": "P1", "text": "twin"}
    write_private(tomb, json.dumps(
        {"bundles": [dict(twin), dict(twin)],
         "recovered": [_legacy_progress_id("P1", "twin")]},
        ensure_ascii=False))
    got = d.take_legacy_pending()
    assert [e["text"] for e in got] == ["twin", "twin"]
    assert got[0]["id"] != got[1]["id"]          # two occurrences, no collapse
    doc = json.loads(tomb.read_text("utf-8"))
    assert doc["recovered"] == []                # refused, not guessed


def test_legacy_progress_unmatched_id_is_carried_forward(tmp_path):
    """Progress that belongs to no current entry is kept verbatim: a later
    merge may add the entry it confirms."""
    d = A2aDigest(_bridge(tmp_path))
    main, tomb = _pending_docs(d)
    main.parent.mkdir(parents=True, exist_ok=True)
    orphan = "a2a_digest_0123456789ab"
    write_private(tomb, json.dumps(
        {"bundles": [{"id": "t1", "peer": "P1", "text": "b"}],
         "recovered": [orphan]}, ensure_ascii=False))
    write_private(main, json.dumps(
        {"bundles": [{"id": "m1", "peer": "P2", "text": "c"}]}, ensure_ascii=False))
    assert sorted(e["id"] for e in d.take_legacy_pending()) == ["m1", "t1"]
    doc = json.loads(tomb.read_text("utf-8"))
    assert orphan in doc["recovered"]

