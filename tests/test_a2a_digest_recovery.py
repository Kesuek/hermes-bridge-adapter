"""Fault-injection tests for the legacy recovery path of the digest engine.

Every test here starts from a crash or corruption state of the pre-revision
pending outbox (``a2a_pending_bundles.json`` / ``.recovered``) or of the
engine state file, never from the happy path: identity collisions, failed
progress writes, restarts, the disposition-ring cap, changed merge heads and
schema violations each have to converge without losing an entry, without a
double offer and without overwriting data the engine could not read.
"""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "wrappers"))

from hermes_bridge_sdk.files import write_private  # noqa: E402
from hermes_bridge_sdk.a2a_digest import (  # noqa: E402
    A2aDigest,
    RECENT_IDS_LIMIT,
    _file_safe,
    _syn_identity,
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in ("A2A_SERIE_GAP", "A2A_DIGEST_WINDOW", "A2A_BURST_CAP",
                 "A2A_COOLDOWN", "A2A_DIGEST_ALLOWLIST"):
        monkeypatch.delenv(name, raising=False)


def _bridge(tmp_path: Path) -> Path:
    d = tmp_path / "bridge"
    d.mkdir(exist_ok=True)
    return d


def _pending_docs(engine):
    main = engine._bridge_dir / "a2a_pending_bundles.json"
    return main, main.with_name("a2a_pending_bundles.json.recovered")


def _inbox_files(d: Path) -> list:
    inbox = d / "inbox" / "a2a"
    return sorted(inbox.glob("*.json")) if inbox.exists() else []


def _fail_unlink_for(path, monkeypatch):
    real = Path.unlink

    def _unlink(self, *args, **kwargs):
        if self == path:
            raise OSError("injected unlink failure")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", _unlink)


# ── recovery identities (injective file names and dedupe ids) ────────


def test_recovery_id_encoding_is_injective_and_keeps_legacy_stems():
    """Two legal ids that share their lossy form (``a:b`` / ``a_b``) may never
    share one inbox file, one payload id or one core dedupe key. Identities
    that were already filesystem-safe keep their historical stem, so every
    file an earlier run wrote under this scheme stays addressable."""
    identities = [
        "a:b", "a_b", "a b", "a/b", "a~b", "a%2fb", "syn:1:deadbeef",
        "syn:2:deadbeef", "syn_1_deadbeef", "plain-id_1.2", "ä", "a_b_", "A:B",
    ]
    stems = [_file_safe(i) for i in identities]
    assert len(set(stems)) == len(identities)
    assert _file_safe("plain-id_1.2") == "plain-id_1.2"
    assert _file_safe("a_b") == "a_b"
    # the escaped namespace is disjoint from every historical stem
    assert _file_safe("a:b").startswith("~") and "a_b" != _file_safe("a:b")
    assert _file_safe("syn:1:deadbeef") != _file_safe("syn_1_deadbeef")


def test_colliding_legacy_ids_write_distinct_files_and_ids(tmp_path):
    """Two legal legacy ids whose lossy stems collided were written to ONE
    inbox file: only the second text survived and both counted as recovered.
    Each identity now gets its own file, payload id and dedupe key, and the
    recovery retires only after both are on disk."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps([
        {"id": "a:b", "peer": "P1", "text": "ONE"},
        {"id": "a_b", "peer": "P1", "text": "TWO"},
    ], ensure_ascii=False))
    engine = A2aDigest(d)
    rows = engine.take_legacy_pending()
    assert sorted(r["id"] for r in rows) == ["a:b", "a_b"]
    paths = [engine.write_legacy_bundle(row) for row in rows]
    assert len({p.name for p in paths}) == 2
    payloads = [json.loads(p.read_text("utf-8")) for p in paths]
    assert sorted(m["text"] for m in payloads) == ["ONE", "TWO"]
    assert len({m["id"] for m in payloads}) == 2
    # I5: the file stem IS the payload id and the dedupe key
    assert sorted(p.stem for p in paths) == sorted(m["id"] for m in payloads)
    assert all(m["metadata"]["dedupe_key"] == m["id"] for m in payloads)
    restarted = A2aDigest(d)                       # one restart later
    assert restarted.take_legacy_pending() == []
    assert not tomb.exists() and not main.exists()


def test_synthetic_identity_stem_is_escaped_and_stable(tmp_path):
    """A colon-carrying synthetic identity adopts its upgrade-stable legacy
    stem while no other identity shares that lossy stem — the same id, the
    same file and the same core dedupe key across restarts, whether or not a
    pre-upgrade inbox file still exists. A colliding pair (``syn:...`` and
    its underscore twin) is ambiguous: both take escaped, distinct stems."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"peer": "P1", "text": "no id"}]}, ensure_ascii=False))
    engine = A2aDigest(d)
    row = engine.take_legacy_pending()[0]
    assert row["id"].startswith("syn:")
    path = engine.write_legacy_bundle(row)
    legacy_stem = "".join(c if (c.isalnum() or c in "-_.")
                          else "_" for c in row["id"])
    assert path.stem == f"a2a_digest_recovered_{legacy_stem}"
    restarted = A2aDigest(d)
    again = restarted.write_legacy_bundle(row)
    assert again.name == path.name                # same id, collapses in core

    # the ambiguous twin pair never shares a file, an id or a dedupe key
    twin = tmp_path / "twin"
    twin.mkdir(parents=True, exist_ok=True)
    d2 = _bridge(twin)
    main2, _tomb2 = _pending_docs(A2aDigest(d2))
    main2.parent.mkdir(parents=True, exist_ok=True)
    write_private(main2, json.dumps([
        {"id": "x:1", "peer": "P1", "text": "same"},
        {"id": "x_1", "peer": "P1", "text": "same"},
    ], ensure_ascii=False))
    engine2 = A2aDigest(d2)
    rows2 = engine2.take_legacy_pending()
    paths2 = [engine2.write_legacy_bundle(r) for r in rows2]
    assert len({p.name for p in paths2}) == 2
    assert any(p.stem.startswith("a2a_digest_recovered_~") for p in paths2)
    payloads2 = [json.loads(p.read_text("utf-8")) for p in paths2]
    assert len({m["id"] for m in payloads2}) == 2
    assert sorted(m["text"] for m in payloads2) == ["same", "same"]


# ── durable recovery progress (no RAM confirmation, no ring) ─────────


def test_failed_progress_write_is_not_a_recovery_success(tmp_path):
    """A tombstone progress write that fails must not be booked as a RAM
    success: the entry stays unconfirmed (durable ``recovered`` unchanged),
    re-offers on the next take — in-process AND after a restart — and the
    tombstone is never retired behind its own progress."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"peer": "P1", "text": "only entry"}]}, ensure_ascii=False))
    engine = A2aDigest(d)
    row = engine.take_legacy_pending()[0]
    engine._write_pending_doc = lambda *a, **kw: (_ for _ in ()).throw(
        OSError("injected progress write"))
    assert engine.write_legacy_bundle(row) is not None
    doc = json.loads(tomb.read_text("utf-8"))
    assert doc["recovered"] == []                  # nothing durable advanced
    assert len(_inbox_files(d)) == 1               # the re-write itself landed
    assert [e["id"] for e in engine.take_legacy_pending()] == [row["id"]]
    assert tomb.exists()
    restarted = A2aDigest(d)                       # RAM never confirmed it
    assert [e["id"] for e in restarted.take_legacy_pending()] == [row["id"]]
    assert restarted.write_legacy_bundle(row) is not None
    assert restarted.take_legacy_pending() == []
    assert not tomb.exists()


def test_a_live_request_id_never_confirms_a_legacy_occurrence(tmp_path):
    """The disposition ring holds live REQUEST ids. A request id that happens
    to equal a legacy entry's id must not retire that entry: it was never
    re-written, so its durable progress stays empty and it keeps offering."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps([
        {"id": "r1", "peer": "P1", "text": "legacy"}], ensure_ascii=False))
    engine = A2aDigest(d)
    engine._remember_bundled([{"id": "r1"}])       # a live bundle carried "r1"
    assert [e["id"] for e in engine.take_legacy_pending()] == ["r1"]
    assert tomb.exists()
    restarted = A2aDigest(d)                       # the ring even persisted
    assert [e["id"] for e in restarted.take_legacy_pending()] == ["r1"]


def test_recovery_completes_beyond_the_ring_cap_with_restart(tmp_path):
    """Progress lives in the tombstone, not in the bounded ring: a recovery
    with more entries than the ring holds finishes across a restart, and no
    confirmed identity is lost when the ring wraps."""
    count = RECENT_IDS_LIMIT + 44
    entries = [{"id": f"r{i:04d}", "ts": 1700000000.0 + i, "peer": "P1",
                "text": f"m{i}"} for i in range(count)]
    assert count > RECENT_IDS_LIMIT
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": entries}, ensure_ascii=False))
    first = A2aDigest(d)
    got = first.take_legacy_pending()
    assert len(got) == count
    for entry in got[:count - 3]:                  # stop short of the end
        first.write_legacy_bundle(entry)
    second = A2aDigest(d)                          # restart
    rest = second.take_legacy_pending()
    assert sorted(e["id"] for e in rest) == [f"r{i:04d}"
                                             for i in range(count - 3, count)]
    for entry in rest:
        second.write_legacy_bundle(entry)
    assert second.take_legacy_pending() == []
    assert not tomb.exists() and not main.exists()


# ── engine state integrity (corrupt E1 is data, never a fresh start) ─


def test_corrupt_state_is_never_overwritten(tmp_path):
    """A corrupt E1 holds the only copy of the buffered entries. The engine
    keeps every byte: no note, no flush and no explicit save may replace it
    with a fresh state (that would ack traffic it can never recover)."""
    d = _bridge(tmp_path)
    engine = A2aDigest(d)
    sf = engine._state_file()
    sf.parent.mkdir(parents=True, exist_ok=True)
    sf.write_text("{broken", encoding="utf-8")
    assert engine._save() is False
    assert engine.note("P1", "P1", "m", msg_id="r1") == "dispatch"
    assert engine.flush_due() == {}
    assert sf.read_text("utf-8") == "{broken"
    restarted = A2aDigest(d)                       # a restart changes nothing
    assert restarted.note("P1", "P1", "m2", msg_id="r2") == "dispatch"
    assert sf.read_text("utf-8") == "{broken"


@pytest.mark.parametrize("payload", [
    {"_recent_ids": "not-a-list"},
    {"_bundled_ids": [1, 2]},
    {"P1": ["not", "a", "state"]},
    {"P1": {"buffer": "not-a-list"}},
    {"P1": {"buffer": [{"ts": "x", "sender": "P1", "text": "m", "id": "r1"}]}},
    {"P1": {"last_inbound_ts": "x"}},
    {"P1": {"state": 7}},
    {"_unknown_ring": []},
])
def test_state_schema_violation_blocks_persist(tmp_path, payload):
    """A parseable but schema-wrong state is as corrupt as invalid JSON (W3:
    wrong types at any nesting level): bytes preserved, publish fails safe."""
    d = _bridge(tmp_path)
    engine = A2aDigest(d)
    sf = engine._state_file()
    sf.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload)
    sf.write_text(raw, encoding="utf-8")
    assert engine._save() is False
    assert engine.note("P1", "P1", "m", msg_id="r1") in ("dispatch", "buffer")
    assert sf.read_text("utf-8") == raw
    assert _inbox_files(d) == []


# ── progress carried across the main→tombstone merge ────────────────


def test_main_only_progress_survives_the_merge(tmp_path):
    """A main document may carry ``recovered`` itself (the legacy code stamped
    progress in whichever file it was writing). The merge carries that
    progress onto the merged per-entry identities, so an already-recovered
    entry is never re-delivered — and it is persisted BEFORE main is
    unlinked."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"id": "done", "peer": "P1", "text": "already"},
        {"id": "open", "peer": "P1", "text": "still owed"},
    ], "recovered": ["done"]}, ensure_ascii=False))
    engine = A2aDigest(d)
    got = engine.take_legacy_pending()
    assert [e["id"] for e in got] == ["open"]      # the confirmed one is gone
    merged = json.loads(tomb.read_text("utf-8"))   # durable before the unlink
    assert merged["recovered"] == ["done"]
    assert not main.exists()
    for entry in got:
        engine.write_legacy_bundle(entry)
    assert engine.take_legacy_pending() == []
    assert not tomb.exists()


def test_main_progress_crash_before_unlink_keeps_progress(tmp_path, monkeypatch):
    """The same carry-over survives a crash between the tombstone write and the
    main unlink: the restarted take reads the progress back and never offers
    the confirmed entry again."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps({"bundles": [
        {"id": "done", "peer": "P1", "text": "already"},
        {"id": "open", "peer": "P1", "text": "owed"},
    ], "recovered": ["done"]}, ensure_ascii=False))
    _fail_unlink_for(main, monkeypatch)
    engine = A2aDigest(d)
    assert [e["id"] for e in engine.take_legacy_pending()] == ["open"]
    restarted = A2aDigest(d)
    assert [e["id"] for e in restarted.take_legacy_pending()] == ["open"]
    assert main.exists()
    assert json.loads(tomb.read_text("utf-8"))["recovered"] == ["done"]


def test_both_source_progress_merges_without_loss(tmp_path):
    """Progress from BOTH sources survives the merge: tombstone-confirmed and
    main-confirmed identities are carried together, only the genuinely open
    ones re-offer — before and after a restart."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps({
        "bundles": [{"id": "t_done", "peer": "P1", "text": "a"},
                    {"id": "t_open", "peer": "P1", "text": "b"}],
        "recovered": ["t_done"]}, ensure_ascii=False))
    write_private(main, json.dumps({
        "bundles": [{"id": "m_done", "peer": "P1", "text": "c"},
                    {"id": "m_open", "peer": "P1", "text": "d"}],
        "recovered": ["m_done"]}, ensure_ascii=False))
    engine = A2aDigest(d)
    assert sorted(e["id"] for e in engine.take_legacy_pending()) == [
        "m_open", "t_open"]
    merged = json.loads(tomb.read_text("utf-8"))
    assert sorted(merged["recovered"]) == ["m_done", "t_done"]
    restarted = A2aDigest(d)
    assert sorted(e["id"] for e in restarted.take_legacy_pending()) == [
        "m_open", "t_open"]
    for entry in restarted.take_legacy_pending():
        restarted.write_legacy_bundle(entry)
    assert restarted.take_legacy_pending() == []
    assert not tomb.exists()


# ── changed merge head: never two generations of one occurrence ─────


def test_changed_head_offers_only_the_tombstone_generation(tmp_path, monkeypatch):
    """The main unlink fails and main is then edited in place. The recomputed
    head no longer matches, so the merge is refused — and the changed main
    generation is NEVER offered beside the absorbed tombstone version (that
    double offer would deliver one occurrence twice)."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps([{"peer": "P1", "text": "old"}]))
    _fail_unlink_for(main, monkeypatch)
    first = A2aDigest(d).take_legacy_pending()
    assert [e["text"] for e in first] == ["old"]
    absorbed = tomb.read_bytes()
    write_private(main, json.dumps([{"peer": "P1", "text": "changed"}]))
    engine = A2aDigest(d)
    second = engine.take_legacy_pending()
    assert [e["text"] for e in second] == ["old"]
    assert [e["id"] for e in second] == [first[0]["id"]]
    assert tomb.read_bytes() == absorbed           # no stamping while blocked
    assert main.exists() and tomb.exists()         # operator repair owns it
    assert [e["text"] for e in engine.take_legacy_pending()] == ["old"]
    assert tomb.read_bytes() == absorbed


def test_restored_head_converges_after_operator_repair(tmp_path, monkeypatch):
    """The changed-head refusal is not a dead end: once the operator restores
    the absorbed head, the next take merges, delivers and retires."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    original = {"bundles": [{"peer": "P1", "text": "old"}]}
    write_private(main, json.dumps(original))
    _fail_unlink_for(main, monkeypatch)
    first = A2aDigest(d).take_legacy_pending()
    write_private(main, json.dumps([{"peer": "P1", "text": "changed"}]))
    engine = A2aDigest(d)
    assert engine.take_legacy_pending()[0]["text"] == "old"
    monkeypatch.undo()
    write_private(main, json.dumps(original))      # operator repair
    repaired = A2aDigest(d)
    got = repaired.take_legacy_pending()
    assert [e["text"] for e in got] == ["old"]
    assert got[0]["id"] == first[0]["id"]
    for entry in got:
        repaired.write_legacy_bundle(entry)
    assert repaired.take_legacy_pending() == []
    assert not main.exists() and not tomb.exists()


# ── legacy schema fail-closed (optional fields, blocked stamping) ────


@pytest.mark.parametrize("field,value", [
    ("ts", "not-a-number"),
    ("ts", True),
    ("ts", None),
    ("sender", 17),
    ("chat_type", ["direct"]),
    ("id", 42),
])
def test_invalid_optional_field_blocks_the_source(tmp_path, field, value):
    """Optional bundle fields are validated deeply. A string ``ts`` (or a
    non-string sender/chat_type/id) makes the SOURCE corrupt: the take offers
    nothing, the main file is not unlinked and no tombstone is written with
    the invalid object inside."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    entry = {"id": "one", "peer": "P1", "text": "m", "ts": 1700000000.0}
    entry[field] = value
    raw = json.dumps({"bundles": [entry]})
    main.write_text(raw, encoding="utf-8")
    engine = A2aDigest(d)
    assert engine.take_legacy_pending() == []
    assert main.read_text("utf-8") == raw
    assert not tomb.exists()
    assert _inbox_files(d) == []


def test_blocked_merge_never_stamps_recovery_progress(tmp_path):
    """A corrupt main source blocks the merge. The valid bare-list tombstone's
    entry still re-offers (read-time identity, nothing stamped durably) —
    writing it must NOT rewrite the tombstone into dict form with progress,
    which would freeze a stamp the matrix forbids while the merge is blocked."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    main.write_text("{broken", encoding="utf-8")
    write_private(tomb, json.dumps([{"peer": "P1", "text": "x"}]))
    tomb_bytes = tomb.read_bytes()
    engine = A2aDigest(d)
    row = engine.take_legacy_pending()[0]
    assert engine.write_legacy_bundle(row) is not None
    assert tomb.read_bytes() == tomb_bytes         # no recovered list, no dict
    assert [e["id"] for e in engine.take_legacy_pending()] == [row["id"]]
    assert [e["id"] for e in A2aDigest(d).take_legacy_pending()] == [row["id"]]


def test_blocked_merge_keeps_dict_tombstone_progress_frozen(tmp_path):
    """The same rule for a dict-form tombstone: its existing progress stays,
    but no new identity is stamped while the main source is corrupt."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    main.write_text("{broken", encoding="utf-8")
    write_private(tomb, json.dumps({
        "bundles": [{"id": "t1", "peer": "P1", "text": "a"},
                    {"id": "t2", "peer": "P1", "text": "b"}],
        "recovered": ["t1"]}))
    tomb_bytes = tomb.read_bytes()
    engine = A2aDigest(d)
    assert [e["id"] for e in engine.take_legacy_pending()] == ["t2"]
    for entry in engine.take_legacy_pending():
        engine.write_legacy_bundle(entry)
    assert tomb.read_bytes() == tomb_bytes
    assert json.loads(tomb.read_text("utf-8"))["recovered"] == ["t1"]


def test_corrupt_tombstone_keeps_main_entries_unstamped(tmp_path):
    """The other corruption direction: the TOMBSTONE is corrupt and main is
    valid. Main's entries re-offer with their read-time identities and keep
    doing so — nothing is stamped durably (the corrupt tombstone has no
    progress to advance and must not be rewritten) and main is never
    unlinked while its merge target cannot be parsed."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    tomb.write_text("{broken", encoding="utf-8")
    write_private(main, json.dumps({"bundles": [
        {"id": "m1", "peer": "P1", "text": "a"},
        {"peer": "P1", "text": "b"},
    ]}, ensure_ascii=False))
    main_bytes, tomb_bytes = main.read_bytes(), tomb.read_bytes()
    engine = A2aDigest(d)
    offered = [e["id"] for e in engine.take_legacy_pending()]
    assert offered[0] == "m1" and offered[1].startswith("syn:")
    for entry in engine.take_legacy_pending():
        assert engine.write_legacy_bundle(entry) is not None
    assert [e["id"] for e in engine.take_legacy_pending()] == offered
    assert main.read_bytes() == main_bytes
    assert tomb.read_bytes() == tomb_bytes


def test_a_live_flush_cannot_confirm_a_same_named_legacy_entry(tmp_path, monkeypatch):
    """End-to-end version of the namespace split: a live flush puts request id
    ``r1`` into the disposition ring, and a legacy tombstone entry that happens
    to carry the same id is still owed a re-write. It keeps offering, the
    tombstone keeps its empty progress and is not retired."""
    monkeypatch.setenv("A2A_SERIE_GAP", "3600")
    monkeypatch.setenv("A2A_BURST_CAP", "1")
    d = _bridge(tmp_path)
    engine = A2aDigest(d)
    assert engine.note("P1", "P1", "first", msg_id="r0") == "dispatch"
    assert engine.note("P1", "P1", "second", msg_id="r1") == "flush"
    assert "r1" in engine._bundled()
    main, tomb = _pending_docs(engine)
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps([{"id": "r1", "peer": "P1",
                                     "text": "legacy"}]))
    assert [e["id"] for e in engine.take_legacy_pending()] == ["r1"]
    assert tomb.exists()
    assert json.loads(tomb.read_text("utf-8"))["recovered"] == []


# ── upgrade compatibility + bounded recovery file names ─────────────


def _fresh_child(script: str, *args) -> dict:
    """Run a snippet in a FRESH python process (restart boundary)."""
    path = os.pathsep.join(
        p for p in (str(ROOT), str(ROOT / "wrappers"),
                    os.environ.get("PYTHONPATH", "")) if p)
    env = {**os.environ, "PYTHONPATH": path,
           "PYTHONDONTWRITEBYTECODE": "1"}
    done = subprocess.run(
        [sys.executable, "-c", script, *map(str, args)],
        capture_output=True, text=True, check=True, env=env)
    return json.loads(done.stdout)


_TAKE_CHILD = (
    "import json, sys\n"
    "from hermes_bridge_sdk.a2a_digest import A2aDigest\n"
    "print(json.dumps(A2aDigest(sys.argv[1]).take_legacy_pending()))\n"
)
_FLUSH_CHILD = (
    "import json, sys\n"
    "from hermes_bridge_sdk.a2a_digest import A2aDigest\n"
    "print(json.dumps(A2aDigest(sys.argv[1]).flush_due()))\n"
)


def _legacy_lossy(value: str) -> str:
    return "".join(c if (c.isalnum() or c in "-_.") else "_" for c in value)


def _preupgrade_inbox_file(d: Path, msg_id: str, peer: str, text: str) -> Path:
    inbox = d / "inbox" / "a2a"
    inbox.mkdir(parents=True, exist_ok=True)
    path = inbox / f"{msg_id}.json"
    write_private(path, json.dumps({
        "id": msg_id, "type": "message", "sender": peer, "text": text,
        "metadata": {"a2a_digest": True, "dedupe_key": msg_id},
    }, ensure_ascii=False))
    return path


def test_upgrade_rewrite_reuses_the_preupgrade_bundle_id(tmp_path):
    """An inbox bundle written BEFORE the upgrade (legacy lossy stem) whose
    progress write failed must be re-written after the upgrade under the SAME
    id — never as a second deliverable file with a different dedupe key."""
    d = _bridge(tmp_path)
    entry = {"peer": "P1", "text": "already published"}
    syn = _syn_identity("tomb", 1, entry)
    legacy_id = "a2a_digest_recovered_" + _legacy_lossy(syn)
    old_path = _preupgrade_inbox_file(d, legacy_id, "P1", entry["text"])
    _main, tomb = _pending_docs(A2aDigest(d))
    tomb.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps({
        "bundles": [{**entry, "id": syn}], "recovered": []},
        ensure_ascii=False))
    engine = A2aDigest(d)
    offered = engine.take_legacy_pending()
    assert [e["id"] for e in offered] == [syn]
    path = engine.write_legacy_bundle(offered[0])
    assert path == old_path
    assert json.loads(path.read_text("utf-8"))["id"] == legacy_id
    assert len(_inbox_files(d)) == 1          # no second deliverable file
    assert _fresh_child(_TAKE_CHILD, d) == []


def test_upgrade_id_survives_a_consumed_preupgrade_file(tmp_path):
    """The pre-upgrade inbox file may already be consumed (deleted) when the
    upgraded engine re-offers an unconfirmed entry whose progress write
    failed. The identity is then still the legacy stem — the same dedupe key
    the core ledger may already hold — never a second deliverable file."""
    d = _bridge(tmp_path)
    entry = {"peer": "P1", "text": "already published"}
    syn = _syn_identity("tomb", 1, entry)
    legacy_id = "a2a_digest_recovered_" + _legacy_lossy(syn)
    old_path = _preupgrade_inbox_file(d, legacy_id, "P1", entry["text"])
    old_path.unlink()                          # the adapter consumed it
    _main, tomb = _pending_docs(A2aDigest(d))
    tomb.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps({
        "bundles": [{**entry, "id": syn}], "recovered": []},
        ensure_ascii=False))
    engine = A2aDigest(d)
    offered = engine.take_legacy_pending()
    assert [e["id"] for e in offered] == [syn]
    path = engine.write_legacy_bundle(offered[0])
    assert path.name == f"{legacy_id}.json"
    assert json.loads(path.read_text("utf-8"))["id"] == legacy_id
    assert len(_inbox_files(d)) == 1


def test_upgrade_rewrite_reuses_preupgrade_long_unicode_bundle_id(tmp_path):
    """The same upgrade rule for a long unicode id the baseline wrote under
    its raw (isalnum) stem: the existing file is adopted by its id."""
    d = _bridge(tmp_path)
    ident = "é" * 40
    legacy_id = "a2a_digest_recovered_" + _legacy_lossy(ident)
    old_path = _preupgrade_inbox_file(d, legacy_id, "P1", "retained")
    _main, tomb = _pending_docs(A2aDigest(d))
    tomb.parent.mkdir(parents=True, exist_ok=True)
    write_private(tomb, json.dumps({
        "bundles": [{"id": ident, "peer": "P1", "text": "retained"}],
        "recovered": []}, ensure_ascii=False))
    engine = A2aDigest(d)
    offered = engine.take_legacy_pending()
    path = engine.write_legacy_bundle(offered[0])
    assert path == old_path
    assert len(_inbox_files(d)) == 1


def test_long_unicode_recovery_id_writes_a_bounded_distinct_stem(tmp_path):
    """A long but legal unicode id must stay writable (bounded, collision-safe
    encoding): percent-escaping alone exceeded NAME_MAX (errno 36) and blocked
    recovery; distinct ids keep distinct stems."""
    a, b = "é" * 40, "é" * 39 + "è"
    stems = [_file_safe(a), _file_safe(b)]
    assert stems[0] != stems[1]
    assert all(len("a2a_digest_recovered_" + s + ".json."
                   + "0" * 32 + ".tmp") < 256 for s in stems)

    d = _bridge(tmp_path)
    main, _tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    write_private(main, json.dumps([
        {"id": a, "peer": "P1", "text": "one"},
        {"id": b, "peer": "P1", "text": "two"},
    ], ensure_ascii=False))
    engine = A2aDigest(d)
    rows = engine.take_legacy_pending()
    paths = [engine.write_legacy_bundle(row) for row in rows]
    assert all(p is not None and p.exists() for p in paths)
    assert len({p.name for p in paths}) == 2
    assert sorted(json.loads(p.read_text("utf-8"))["text"]
                  for p in paths) == ["one", "two"]
    assert _fresh_child(_TAKE_CHILD, d) == []


# ── E1 required fields are schema-strict (W3) ────────────────────────


@pytest.mark.parametrize("entry", [
    {"sender": "P1", "text": "missing ts"},
    {"ts": 1.0, "text": "missing sender"},
    {"ts": 1.0, "sender": "P1", "text": None},
    {"ts": True, "sender": "P1", "text": "bool ts"},
])
def test_e1_missing_required_buffer_fields_blocks_persist(tmp_path, entry):
    """A peer-state buffer entry missing a required field (ts/sender/text) is
    corrupt data (W3): bytes preserved, nothing persisted, flush never raises —
    in-process and after a fresh-process restart."""
    d = _bridge(tmp_path)
    engine = A2aDigest(d)
    sf = engine._state_file()
    sf.parent.mkdir(parents=True, exist_ok=True)
    bad = {"P1": {"state": "digesting", "buffer": [entry],
                  "last_msg_ts": 1.0, "last_inbound_ts": 1.0,
                  "digest_until": 0.0, "cooldown_until": 0.0}}
    raw = json.dumps(bad, ensure_ascii=False)
    sf.write_text(raw, encoding="utf-8")
    assert engine._save() is False
    assert sf.read_text("utf-8") == raw
    assert engine.flush_due() == {}
    assert sf.read_text("utf-8") == raw
    assert _fresh_child(_FLUSH_CHILD, d) == {}
    assert sf.read_text("utf-8") == raw


@pytest.mark.parametrize("state", [
    {"buffer": []},
    {"state": "digesting", "buffer": []},
    {"state": "digesting", "buffer": [], "last_msg_ts": 0.0,
     "last_inbound_ts": 0.0, "digest_until": 0.0, "cooldown_until": "x"},
])
def test_e1_missing_required_peer_state_fields_blocks_persist(tmp_path,
                                                             state):
    """The peer state itself is schema-strict: missing/wrong machine fields
    are corrupt, never silently replaced by a fresh shape on the next save."""
    d = _bridge(tmp_path)
    engine = A2aDigest(d)
    sf = engine._state_file()
    sf.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps({"P1": state})
    sf.write_text(raw, encoding="utf-8")
    assert engine._save() is False
    assert sf.read_text("utf-8") == raw


# ── main progress survives a failed merge write (per-source progress) ─


def test_failed_merge_write_honors_confirmed_main_progress(tmp_path,
                                                           monkeypatch):
    """The merge write fails while main durably confirms ``done`` in its own
    ``recovered`` list: the retry must offer ONLY ``open`` — never re-offer the
    already-confirmed entry — and leave both sources untouched."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    doc = {"bundles": [{"id": "done", "peer": "P1", "text": "a"},
                       {"id": "open", "peer": "P1", "text": "b"}],
           "recovered": ["done"]}
    raw = json.dumps(doc, ensure_ascii=False)
    main.write_text(raw, encoding="utf-8")
    engine = A2aDigest(d)
    engine._write_pending_doc = lambda *a, **kw: (_ for _ in ()).throw(
        OSError("injected merge write failure"))
    first = engine.take_legacy_pending()
    assert [e["id"] for e in first] == ["open"]
    assert main.read_text("utf-8") == raw
    assert not tomb.exists()
    assert [e["id"] for e in _fresh_child(_TAKE_CHILD, d)] == ["open"]


# ── stamped synthetic ids: source + ordinal consistency are validated ─


def test_duplicate_stamped_synthetic_ordinal_blocks_source(tmp_path):
    """Two entries carrying the SAME stamped synthetic id (collapsed ordinal)
    contradict I3/W3: the source is corrupt, nothing is offered, nothing is
    rewritten or retired — before and after a fresh-process restart."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    entry = {"peer": "P1", "text": "same"}
    entry["id"] = _syn_identity("tomb", 1, entry)
    raw = json.dumps({"bundles": [entry, dict(entry)], "recovered": []},
                     ensure_ascii=False)
    write_private(tomb, raw)
    engine = A2aDigest(d)
    assert engine.take_legacy_pending() == []
    assert tomb.read_text("utf-8") == raw
    assert _fresh_child(_TAKE_CHILD, d) == []
    assert tomb.read_text("utf-8") == raw


def test_stamped_synthetic_ordinal_mismatch_blocks_source(tmp_path):
    """A stamped ``syn:<ordinal>:<hash>`` whose ordinal does not match the
    entry's frozen source position (or whose scope does not match the file)
    is corrupt, not silently re-identified."""
    d = _bridge(tmp_path)
    main, tomb = _pending_docs(A2aDigest(d))
    main.parent.mkdir(parents=True, exist_ok=True)
    entry = {"peer": "P1", "text": "one"}
    entry["id"] = _syn_identity("tomb", 2, entry)   # ordinal 2 at position 1
    raw = json.dumps({"bundles": [entry], "recovered": []},
                     ensure_ascii=False)
    write_private(tomb, raw)
    engine = A2aDigest(d)
    assert engine.take_legacy_pending() == []
    assert tomb.read_text("utf-8") == raw

    tomb.unlink()
    main_entry = {"peer": "P1", "text": "m"}
    main_entry["id"] = _syn_identity("tomb", 1, main_entry)  # wrong source
    main_raw = json.dumps([main_entry], ensure_ascii=False)
    main.write_text(main_raw, encoding="utf-8")
    restarted = A2aDigest(d)
    assert restarted.take_legacy_pending() == []
    assert main.read_text("utf-8") == main_raw
