"""Tests for the relay node-cli shim (wrappers/hermes_bridge_sdk/node_cli.py).

Pins the repo-side counterpart of the deployed a2a-wrapper's transport
defaults: the 2026-08 stale-binary finding (node-cli → iowap-cli rename,
live 2026-12-08) must not be repeatable —

- the CLI path resolves env A2A_NODE_CLI → ~/.relay/node.yaml
  node_cli_path → legacy default, with provenance;
- submit_stage fails LOUD and honestly (ok=False + reason), retries a
  bounded number of times, re-resolves the binary per attempt
  (self-healing after a mid-run fix), and NEVER retries a timeout;
- a failed send can never be stamped "delivered" (the sent.log-row-only
  fraud point: the row was written before the submit, so a dead transport
  still left a "Delivered …" row).
"""
import json
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "wrappers"))

from hermes_bridge_sdk.node_cli import (  # noqa: E402
    DELIVERED_FAILED,
    DELIVERED_OK,
    DELIVERED_SKIPPED,
    _parse_node_yaml_cli,
    resolve_node_cli,
    stamp_delivery,
    submit_stage,
)

KNOBS = ("A2A_NODE_CLI", "A2A_CALLBACK_RETRIES", "A2A_CALLBACK_BACKOFF")


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient node-cli knob may influence the chain under test."""
    for name in KNOBS:
        monkeypatch.delenv(name, raising=False)


def _fake_cli(out_file: Path, exit_code: int, sleep_s: float = 0.0) -> Path:
    """Write an executable shell script recording its argv, then exiting.

    Each line of out_file is one invocation's argv ($@).
    """
    script = out_file.parent / f"{out_file.name}.cli"
    script.write_text(
        "#!/bin/sh\n"
        f'printf \'%s\\n\' "$@" >> "{out_file}"\n'
        + (f"sleep {sleep_s}\n" if sleep_s else "")
        + f"exit {exit_code}\n",
        "utf-8",
    )
    script.chmod(0o755)
    return script


def _cli_runs(out_file: Path) -> int:
    if not out_file.exists():
        return 0
    return len(out_file.read_text("utf-8").splitlines()) // 6  # 6 argv elements per run


# ── resolve chain ────────────────────────────────────────────────────


def test_env_wins_over_node_yaml(tmp_path, monkeypatch):
    monkeypatch.setenv("A2A_NODE_CLI", "/opt/override/cli")
    ny = tmp_path / "node.yaml"
    ny.write_text('node_cli_path: "/relay/written/cli"\n', "utf-8")
    assert resolve_node_cli(node_yaml=ny) == ("/opt/override/cli", "env")


def test_env_empty_string_falls_through(tmp_path, monkeypatch):
    monkeypatch.setenv("A2A_NODE_CLI", "   ")
    ny = tmp_path / "node.yaml"
    ny.write_text('node_cli_path: "/relay/written/cli"\n', "utf-8")
    assert resolve_node_cli(node_yaml=ny) == ("/relay/written/cli", "node_yaml")


def test_node_yaml_quoted_wins_when_no_env(tmp_path):
    ny = tmp_path / "node.yaml"
    ny.write_text('node_cli_path: "/home/felix/projects/iowap-node/.venv/bin/iowap-cli"\n', "utf-8")
    assert resolve_node_cli(node_yaml=ny) == (
        "/home/felix/projects/iowap-node/.venv/bin/iowap-cli",
        "node_yaml",
    )


def test_node_yaml_live_shape(tmp_path):
    """The relay's real node.yaml: key on line 1, then a large capabilities
    document — only the exact flat key counts."""
    ny = tmp_path / "node.yaml"
    ny.write_text(
        'node_cli_path: "/home/felix/projects/iowap-node/.venv/bin/iowap-cli"\n'
        "capabilities:\n"
        "- name: chat.ai\n"
        "  description: 'General chat — takes prompt, returns text.'\n"
        "  input_schema:\n"
        "    fields:\n"
        "      prompt:\n"
        "        description: 'The main instruction.'\n",
        "utf-8",
    )
    path, source = resolve_node_cli(node_yaml=ny)
    assert source == "node_yaml"
    assert path.endswith("iowap-cli")


def test_node_yaml_unquoted_value(tmp_path):
    ny = tmp_path / "node.yaml"
    ny.write_text("node_cli_path: /some/plain/path\n", "utf-8")
    assert resolve_node_cli(node_yaml=ny) == ("/some/plain/path", "node_yaml")


def test_corrupt_node_yaml_falls_to_legacy(tmp_path):
    ny = tmp_path / "node.yaml"
    ny.write_bytes(b"\x00\xff\xfe-not-decodable-garbage")  # invalid utf-8 on disk
    path, source = resolve_node_cli(node_yaml=ny)
    assert source == "legacy"
    assert path.endswith("node-cli")


def test_node_yaml_without_key_falls_to_legacy(tmp_path):
    ny = tmp_path / "node.yaml"
    ny.write_text("other_key: value\n", "utf-8")
    assert resolve_node_cli(node_yaml=ny)[1] == "legacy"


def test_legacy_fallback_is_the_stale_binary_name(tmp_path):
    """Regression pin: the legacy default is exactly the documented stale
    path (source "legacy" is the loud flag for it)."""
    path, source = resolve_node_cli(node_yaml=tmp_path / "absent.yaml")
    assert source == "legacy"
    assert path.endswith("iowap-node/.venv/bin/node-cli")


# ── node.yaml field parse (stdlib-only helper) ───────────────────────


def test_parse_node_yaml_variants():
    assert _parse_node_yaml_cli('node_cli_path: "/a/b iowap-cli"') == "/a/b iowap-cli"
    assert _parse_node_yaml_cli("node_cli_path: '/a/b'  # relay-managed") == "/a/b"
    assert _parse_node_yaml_cli("node_cli_path: /unquoted/x # cmt") == "/unquoted/x"
    assert _parse_node_yaml_cli("node_cli_path:\n-other") == ""          # unusable
    assert _parse_node_yaml_cli('node_cli_path: "unterminated') == ""   # unusable
    assert _parse_node_yaml_cli("") == ""
    # indented same-name key inside a nested block must NOT match
    assert _parse_node_yaml_cli("outer:\n  node_cli_path: /nested") == ""


# ── submit_stage: success + exact argv assembly ──────────────────────


def test_submit_success_and_stage_assembly(tmp_path):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=0)
    payload = {"from": "SRCNODE", "text": "grüße", "reply_to": None}
    ok, detail = submit_stage("a2a.inbox", payload, "T7B9P4FM", node_cli=str(cli),
                              attempts=1, env={})
    assert ok is True and detail == ""
    lines = out.read_text("utf-8").splitlines()
    assert lines == [
        "task",
        "submit",
        "--stage",
        f"a2a.inbox:{json.dumps(payload)}",  # byte-compatible with the wrapper f-string
        "--owner",
        "T7B9P4FM",
    ]


def test_submit_failure_rc_neq_zero_is_loud(tmp_path):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=3)
    ok, detail = submit_stage("cap", {"a": 1}, "NODE1234", node_cli=str(cli),
                              attempts=1, env={})
    assert ok is False
    assert "rc=3" in detail


# ── submit_stage: bounded retry ──────────────────────────────────────


def test_default_attempts_three(tmp_path, monkeypatch):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=4)
    # sleep seam: patch node_cli._sleep, NEVER the stdlib time module — a
    # module-attr patch of time.sleep is global and would record/void any
    # other thread's sleeps during the window (full-suite flake).
    monkeypatch.setattr("hermes_bridge_sdk.node_cli._sleep", lambda s: None)
    ok, _ = submit_stage("cap", {}, "N", node_cli=str(cli), env={})
    assert ok is False
    assert _cli_runs(out) == 3  # default: 1 + A2A_CALLBACK_RETRIES default 2


def test_retries_zero_env_is_no_retry(tmp_path):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=4)
    ok, _ = submit_stage("cap", {}, "N", node_cli=str(cli), env={"A2A_CALLBACK_RETRIES": "0"})
    assert ok is False
    assert _cli_runs(out) == 1


def test_backoff_sleeps_consumed_in_order(tmp_path, monkeypatch):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=4)
    slept: list = []
    monkeypatch.setattr("hermes_bridge_sdk.node_cli._sleep", lambda s: slept.append(s))
    submit_stage("cap", {}, "N", node_cli=str(cli), attempts=4, backoff=(2.0, 8.0, 20.0), env={})
    assert slept == [2.0, 8.0, 20.0]


def test_timeout_never_retried(tmp_path):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=0, sleep_s=5)
    ok, detail = submit_stage("cap", {}, "N", node_cli=str(cli), attempts=3,
                              backoff=(0.0, 0.0), timeout=0.3, env={})
    assert ok is False
    assert "timed out" in detail
    assert _cli_runs(out) == 1  # submit state unknown -> no duplicate task


def test_retries_are_backed_off_not_looped(tmp_path, monkeypatch):
    """The bounded-retry loop-risk pin: retries sleep, cap out, and give
    up loudly — no unbounded resubmit of a permanent failure."""
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=9)
    monkeypatch.setattr("hermes_bridge_sdk.node_cli._sleep", lambda s: None)
    ok, detail = submit_stage("cap", {}, "N", node_cli=str(cli),
                              env={"A2A_CALLBACK_RETRIES": "5"})
    assert ok is False and "rc=9" in detail
    assert _cli_runs(out) == 6  # hard cap: attempts consumed exactly once


# ── submit_stage: self-healing resolution per attempt ────────────────


def test_missing_binary_retried_with_fresh_resolution(tmp_path):
    """THE incident class: attempt 1 resolves to a binary that vanished
    (FileNotFoundError) — attempt 2 re-resolves and finds the renamed
    binary. A mid-run fix (env/node.yaml) heals the transport without a
    wrapper restart."""
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=0)
    stale = tmp_path / "gone" / "node-cli"  # never created
    resolutions = [(str(stale), "legacy"), (str(cli), "node_yaml")]
    ok, detail = submit_stage("cap", {"t": "x"}, "N", resolver=lambda env=None: resolutions.pop(0),
                              backoff=(0.0,), env={})
    assert ok is True and detail == ""
    assert len(resolutions) == 0  # both attempts resolved fresh


def test_missing_binary_exhausted_reports_binary_path(tmp_path):
    stale = tmp_path / "gone" / "node-cli"  # never created
    ok, detail = submit_stage("cap", {}, "N", node_cli=str(stale), attempts=1, env={})
    assert ok is False
    assert "node-cli" in detail


def test_resolver_overrides_explicit_path_each_attempt(tmp_path):
    out = tmp_path / "runs"
    cli = _fake_cli(out, exit_code=0)
    ok, _ = submit_stage("cap", {}, "N", node_cli="/definitely/absent",
                         resolver=lambda env=None: (str(cli), "env"),
                         backoff=(0.0,), env={})
    assert ok is True


# ── stamp_delivery: the fraud point ──────────────────────────────────


def test_delivered_only_for_confirmed_submit():
    rec = {"ts": "t", "target": "PEER"}
    stamp_delivery(rec, DELIVERED_OK)
    assert rec["delivered"] is True
    assert "delivery_error" not in rec


def test_failed_submit_is_never_delivered(tmp_path):
    """The sent.log-row-only case: a submit that did NOT go through must
    produce delivered=false + the failure reason — never a delivery row."""
    ok, detail = submit_stage("cap", {}, "N", node_cli="/absent/binary",
                              attempts=1, env={})
    assert ok is False
    rec = {"ts": "t", "target": "T7B9P4FM", "text": "hello"}
    stamp_delivery(rec, DELIVERED_FAILED, detail)
    assert rec["delivered"] is False
    assert rec["delivery_error"] == detail
    assert rec["delivery_error"]  # non-empty reason


def test_skipped_attempt_accounts_null_not_true():
    rec = {}
    stamp_delivery(rec, DELIVERED_SKIPPED, "probe")
    assert rec["delivered"] is None
    assert rec["delivery_note"] == "probe"
    # a falsy-null row is intentionally NOT True — grep("delivered\": true") cannot hit it
    assert rec.get("delivered") is not True


def test_failed_without_detail_defaults_to_unknown():
    rec = {}
    stamp_delivery(rec, DELIVERED_FAILED, None)
    assert rec["delivered"] is False
    assert rec["delivery_error"] == "unknown"


def test_vocabulary_is_stable_strings():
    assert DELIVERED_OK == "delivered"
    assert DELIVERED_FAILED == "failed"
    assert DELIVERED_SKIPPED == "skipped"


def test_missing_node_yaml_falls_to_legacy_constant(tmp_path):
    """The legacy fallback is the module's own LEGACY_NODE_CLI constant —
    the test must not pin an authoring-machine absolute path (portable
    across users/CI)."""
    from hermes_bridge_sdk import node_cli as m
    path, source = resolve_node_cli(node_yaml=tmp_path / "absent.yaml")
    assert (path, source) == (m.LEGACY_NODE_CLI, "legacy")


def test_legacy_default_is_home_derived(monkeypatch):
    """The legacy fallback derives from the CURRENT user's home — never an
    absolute path baked at authoring time."""
    import importlib
    from hermes_bridge_sdk import node_cli as m
    fake = Path("/opt/fake-home")
    monkeypatch.setattr(m.Path, "home", classmethod(lambda cls: fake))
    importlib.reload(m)
    try:
        assert m.LEGACY_NODE_CLI == str(
            fake / "projects" / "iowap-node" / ".venv" / "bin" / "node-cli")
    finally:
        importlib.reload(m)
