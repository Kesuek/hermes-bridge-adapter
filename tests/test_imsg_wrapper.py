"""Tests for the imsg-wrapper (SCP StrictHostKeyChecking).

The wrapper file ``wrappers/imsg-wrapper.py`` uses a hyphen in its filename
(the repo convention for wrappers — they're scripts, not importable modules),
so we load it via ``importlib`` against the absolute file path.

These tests focus on ``build_inbox_msg``'s SCP attachment pull: the SCP command
must NOT disable SSH host-key checking. The bug pre-fix was
``StrictHostKeyChecking=no`` at the single SCP call site in the wrapper.
"""
import importlib.util
import subprocess
import sys
from pathlib import Path

import threading
import time as _time

import pytest

ROOT = Path(__file__).resolve().parent.parent
WRAPPER_PATH = ROOT / "wrappers" / "imsg-wrapper.py"


def _load_wrapper_module():
    """Load ``wrappers/imsg-wrapper.py`` as a module (hyphen in filename)."""
    spec = importlib.util.spec_from_file_location(
        "imsg_wrapper_under_test", str(WRAPPER_PATH)
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules["imsg_wrapper_under_test"] = mod
    spec.loader.exec_module(mod)
    return mod


# ── SCP must enforce StrictHostKeyChecking=yes ────────────────


def test_scp_pull_uses_strict_host_key_checking(monkeypatch, tmp_path):
    """Evidence: the SCP attachment pull must NOT use
    ``StrictHostKeyChecking=no`` and MUST use ``StrictHostKeyChecking=yes``.

    Pre-fix the wrapper builds the scp command with ``-o StrictHostKeyChecking=no``
    which opens an SSH-MITM window on every media download. The remote host is
    already in ``~/.ssh/known_hosts`` (the main SSH path ``ssh_run`` uses the
    OpenSSH default), so enforcing ``yes`` is a drop-in and fails closed if the
    host is ever unknown.
    """
    w = _load_wrapper_module()

    # Point the wrapper's globals at a temp bridge dir + a fake SSH host so the
    # SCP path is taken for an attachment whose src does not exist locally.
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    monkeypatch.setattr(w, "BRIDGE_DIR", bridge_dir)
    monkeypatch.setattr(w, "SSH_HOST", "user@host")

    # Capture every subprocess.run call so we can inspect the scp argv.
    calls = []

    class _FakeResult:
        returncode = 0
        stderr = ""
        stdout = ""

    def fake_run(cmd, *a, **k):
        calls.append(list(cmd))
        return _FakeResult()

    # Patch subprocess.run on the wrapper's own subprocess reference (the
    # wrapper does `import subprocess` then calls `subprocess.run`).
    monkeypatch.setattr(w.subprocess, "run", fake_run)

    # An attachment whose original_path does not exist locally → triggers the
    # SCP branch in build_inbox_msg.
    raw = {
        "attachments": [
            {"original_path": "~/missing.jpg", "mime_type": "image/jpeg"}
        ],
        "chat_identifier": "u1",
        "sender": "u1",
        "id": "m1",
    }
    w.build_inbox_msg(raw)

    scp_calls = [c for c in calls if c and c[0] == "scp"]
    assert scp_calls, "scp should be invoked for a missing local attachment"
    joined = " ".join(scp_calls[0])

    assert "StrictHostKeyChecking=no" not in joined, (
        "SCP attachment pull must not disable host key checking; "
        f"got: {joined}"
    )
    assert "StrictHostKeyChecking=yes" in joined, (
        "SCP attachment pull must enforce StrictHostKeyChecking=yes; "
        f"got: {joined}"
    )

# ── watch loop must bump last_seen (history race) ────────────


def _patch_no_subprocess(monkeypatch):
    """Neutralise any subprocess call a stray code path might make."""
    class _FakeResult:
        returncode = 0
        stdout = ""
        stderr = ""

    def fake(*a, **k):
        return _FakeResult()

    def no_popen(*a, **k):
        raise AssertionError("no Popen expected")

    monkeypatch.setattr(subprocess, "run", fake)
    monkeypatch.setattr(subprocess, "Popen", no_popen)


def _load_w():
    return _load_wrapper_module()


def test_bump_last_seen_updates_state(monkeypatch, tmp_path):
    """_bump_last_seen must write the message id into last_seen.json
    so the history safety net skips already-delivered messages."""
    w = _load_w()
    monkeypatch.setattr(w, "STATE_FILE", tmp_path / "state" / "last_seen.json")
    _patch_no_subprocess(monkeypatch)

    w._bump_last_seen({"id": 3477, "chat_id": "42"})

    state = w.load_last_seen(w.STATE_FILE)
    assert state.get("42") == 3477


def test_bump_last_seen_monotonic(monkeypatch, tmp_path):
    """An older message id must never move last_seen backwards."""
    w = _load_w()
    monkeypatch.setattr(w, "STATE_FILE", tmp_path / "state" / "last_seen.json")
    _patch_no_subprocess(monkeypatch)

    w.save_last_seen({"42": 4000}, w.STATE_FILE)
    w._bump_last_seen({"id": 3477, "chat_id": "42"})

    state = w.load_last_seen(w.STATE_FILE)
    assert state.get("42") == 4000


def test_history_poll_skips_watch_seen_messages(monkeypatch, tmp_path):
    """Evidence: after the watch loop bumps last_seen, the history
    safety net must NOT re-write the same message to the inbox (the race
    that produced duplicate dispatches + reply_map entries).

    Reproduces the live pattern: watch delivered msg 3477 → adapter
    unlinked the inbox file → history poll re-delivered it 13 s later.
    """
    w = _load_w()
    monkeypatch.setattr(w, "STATE_FILE", tmp_path / "state" / "last_seen.json")
    _patch_no_subprocess(monkeypatch)

    # The watch loop has delivered msg 3477 and bumped last_seen.
    w._bump_last_seen({"id": 3477, "chat_id": "42"})

    # History poll sees the same message via `imsg chats` + `imsg history`.
    def fake_ssh_run(cmd, timeout=30):
        res = type("R", (), {})()
        res.returncode = 0
        if "imsg chats" in cmd:
            res.stdout = '{"id": "42", "identifier": "u1"}\n'
            res.stderr = ""
        else:  # imsg history
            res.stdout = '{"id": 3477, "sender": "u1", "text": "hello"}\n'
            res.stderr = ""
        return res

    monkeypatch.setattr(w, "ssh_run", fake_ssh_run)

    written = []
    monkeypatch.setattr(
        w, "write_inbox_private", lambda *a, **k: written.append(a)
    )

    last_seen = w.load_last_seen(w.STATE_FILE)
    last_seen = w.poll_history_once(last_seen)
    w.save_last_seen(last_seen, w.STATE_FILE)

    assert not written, (
        "history poll must not re-deliver a message the watch loop "
        f"already delivered; wrote: {written}"
    )


def test_history_loop_rereads_state_each_poll(monkeypatch, tmp_path):
    """Follow-up: history_loop must reload the state file before
    every poll — the watch loop bumps last_seen concurrently, and saving a
    stale local dict rolls the bump back (read-modify-write race that
    re-delivered msg 3481 in production)."""
    w = _load_w()
    state_file = tmp_path / "state" / "last_seen.json"
    monkeypatch.setattr(w, "STATE_FILE", state_file)
    _patch_no_subprocess(monkeypatch)

    # Watch loop bumps 3481 into the state file before the first poll runs.
    w.save_last_seen({"4": 3481}, w.STATE_FILE)
    seen_states = []

    def fake_poll(ls):
        seen_states.append(dict(ls))
        return ls

    monkeypatch.setattr(w, "poll_history_once", fake_poll)

    # Run exactly one iteration by raising after the first save. The stop
    # exception must not escape the bare thread target — Python would
    # report PytestUnhandledThreadException on every run. And the join
    # deadline fails the test LOUD instead of leaking a live history thread
    # into later tests (full-suite flake: a leaked thread's
    # sleeps landed in the node_cli backoff recorder).
    orig_save = w.save_last_seen

    def save_then_stop(state, path):
        orig_save(state, path)
        raise KeyboardInterrupt  # intended one-iteration stop

    monkeypatch.setattr(w, "save_last_seen", save_then_stop)

    def run_history_once():
        try:
            w.history_loop()
        except KeyboardInterrupt:
            pass  # expected stop, swallowed in-thread

    th = threading.Thread(target=run_history_once, daemon=True)
    th.start()
    th.join(timeout=5)
    assert not th.is_alive(), (
        "history_loop thread must stop deterministically — did history_loop "
        "reach the interrupted save_last_seen?"
    )

    assert seen_states and seen_states[0].get("4") == 3481, (
        f"history_loop must re-read the state file before polling, saw: {seen_states}"
    )


# ── talk-wrapper saves last_seen after every inbox write ──────


def test_talk_poll_once_persists_frontier_per_write(monkeypatch, tmp_path):
    """Crash between write_inbox_private and save_last_seen must not
    re-poll the same messages with fresh SDK UUIDs (defeating the
    adapter's dedup). The wrapper must persist the frontier immediately
    after each successful write."""
    talk = _load_wrapper_module_by_path(
        ROOT / "wrappers" / "talk-wrapper.py", "talk_wrapper_under_test")
    talk.STATE_FILE = tmp_path / "state" / "talk" / "last_seen.json"

    written = []
    monkeypatch.setattr(talk, "write_inbox_private", lambda b, d: written.append(d))
    monkeypatch.setattr(talk, "get_rooms", lambda: [{"token": "t1", "type": 3, "name": "R"}])
    monkeypatch.setattr(talk, "get_chat", lambda token, limit=20: [
        {"id": 10, "actorId": "someone", "message": "a"},
        {"id": 11, "actorId": "someone", "message": "b"},
    ])
    monkeypatch.setattr(talk, "is_own", lambda raw: False)

    saved = {}
    real_save = talk.save_last_seen
    def fake_save(state, path):
        saved["state"] = dict(state)
        real_save(state, path)
    monkeypatch.setattr(talk, "save_last_seen", fake_save)

    talk.poll_once({})

    # Frontier persisted after the LAST write matches the last delivered id.
    assert len(written) == 2
    assert saved["state"]["t1"] == 11


def _load_wrapper_module_by_path(path, name):
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_send_reports_missing_attachment_as_failure(monkeypatch, tmp_path):
    """An attachment row whose file is missing must be reported as a
    delivery failure — the SDK drain deletes the row otherwise and the
    attachment silently never arrives."""
    mod = _load_wrapper_module()
    monkeypatch.setattr(mod, "BRIDGE_DIR", tmp_path)
    monkeypatch.setattr(mod, "resolve_chat_identifier", lambda t: "+123456")
    sent = []

    def _ok(cmd):
        sent.append(cmd)
        return type("R", (), {"returncode": 0, "stderr": ""})()

    monkeypatch.setattr(mod, "ssh_run", _ok)
    missing = {"type": "image", "path": "media/outgoing/nope.png"}
    assert mod.send_imessage("chat@example.com", "the text", [missing]) is False
    # NOTHING went out: the retry would re-send already-delivered parts
    # otherwise — delivery of one row is all-or-nothing at the gate
    assert sent == []


def test_send_succeeds_when_attachments_present(monkeypatch, tmp_path):
    """Sanity: an existing attachment path keeps the success contract."""
    mod = _load_wrapper_module()
    bdir = tmp_path / "bridge"
    (bdir / "media" / "outgoing").mkdir(parents=True)
    (bdir / "media" / "outgoing" / "pic.png").write_bytes(b"x")
    monkeypatch.setattr(mod, "BRIDGE_DIR", bdir)
    monkeypatch.setattr(mod, "resolve_chat_identifier", lambda t: "+123456")
    sent = []
    monkeypatch.setattr(mod, "ssh_run",
                        lambda cmd: (sent.append(cmd) or type("R", (), {"returncode": 0, "stderr": ""})()))
    att = {"type": "image", "path": "media/outgoing/pic.png"}
    assert mod.send_imessage("chat@example.com", "the text", [att]) is True
    # the attachment must ACTUALLY go out (no silent text-only success)
    assert any("--file" in c and "pic.png" in c for c in sent)


def test_send_attachment_only_row_delivers_file(monkeypatch, tmp_path):
    """An attachment-only row (no text) with the file on disk must perform
    the SSH send — the SDK deletes the row on success, so returning
    True without sending silently loses the attachment."""
    mod = _load_wrapper_module()
    bdir = tmp_path / "bridge"
    (bdir / "media" / "outgoing").mkdir(parents=True)
    (bdir / "media" / "outgoing" / "only.png").write_bytes(b"x")
    monkeypatch.setattr(mod, "BRIDGE_DIR", bdir)
    monkeypatch.setattr(mod, "resolve_chat_identifier", lambda t: "+123456")
    sent = []
    monkeypatch.setattr(mod, "ssh_run", lambda cmd: (sent.append(cmd) or type("R", (), {"returncode": 0, "stderr": ""})()))
    att = {"type": "image", "path": "media/outgoing/only.png"}
    assert mod.send_imessage("chat@example.com", "", [att]) is True
    assert any("--file" in c for c in sent)
