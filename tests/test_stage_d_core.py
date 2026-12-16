"""Stage D core contracts: Envelope, Auth, Router and commands.parse."""

from __future__ import annotations

import dataclasses
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter.auth import Auth  # noqa: E402
from adapter.commands import parse  # noqa: E402
from adapter.config import BridgeManifest  # noqa: E402
from adapter.contracts import Copy, Envelope, Target  # noqa: E402
from adapter.router import Router  # noqa: E402


class _Host:
    def __init__(self, manifests=None, bridges=None, allowed=True):
        self._manifests = manifests or {}
        self._bridges = list(bridges if bridges is not None else self._manifests)
        self.allowed = allowed
        self.calls = []

    def _is_user_allowed(self, bridge, user_id):
        self.calls.append((bridge, user_id))
        return self.allowed


def _env(**kw):
    base = dict(
        id="m1", origin="bridge", bridge="imsg", chat_id="u1",
        sender="alex", sender_name="Alex", text="hi",
    )
    base.update(kw)
    return Envelope(**base)


# ── Envelope ─────────────────────────────────────────────────────────

def test_envelope_is_frozen_and_carries_wrapper_fields():
    raw = {"id": "m1", "sender": "alex", "text": "hi",
           "chat": {"id": "u1", "type": "group"}, "sender_name": "Alex"}
    env = Envelope.from_wrapper("imsg", raw)
    assert env.id == "m1"
    assert env.bridge == "imsg"
    assert env.chat_id == "u1"
    assert env.chat_type == "group"
    assert env.sender == "alex"
    assert env.sender_name == "Alex"
    assert env.text == "hi"
    assert env.raw is raw
    with pytest.raises(dataclasses.FrozenInstanceError):
        env.text = "changed"
    assert isinstance(env.attachments, tuple)


# ── Auth ─────────────────────────────────────────────────────────────

def test_auth_checks_bridge_origin_with_qualified_id():
    host = _Host(allowed=True)
    gate = Auth(host).check(_env())
    assert gate.passed
    assert host.calls == [("imsg", "imsg~alex")]


def test_auth_drops_unauthorized_bridge_sender():
    host = _Host(allowed=False)
    gate = Auth(host).check(_env(sender="mallory"))
    assert not gate.passed
    assert gate.drop_reason == "unauthorized"


@pytest.mark.parametrize("origin", ["llm", "cron", "unified"])
def test_auth_skips_internal_origins(origin):
    host = _Host(allowed=False)
    gate = Auth(host).check(_env(origin=origin, sender="anyone"))
    assert gate.passed
    assert host.calls == []


def test_auth_fails_closed_when_predicate_raises():
    class _Broken(_Host):
        def _is_user_allowed(self, bridge, user_id):
            raise RuntimeError("boom")

    gate = Auth(_Broken()).check(_env())
    assert not gate.passed
    assert gate.drop_reason == "unauthorized"


# ── Router.resolve ───────────────────────────────────────────────────

def _router():
    manifests = {
        "imsg": BridgeManifest(name="imsg", target_format=["email"]),
        "talk": BridgeManifest(name="talk", target_format=["chat_id"]),
    }
    return Router(_Host(manifests=manifests))


def test_router_resolves_bridge_address():
    target = _router().resolve("imsg~alice@example.com")
    assert target.scope == "bridge"
    assert target.bridge == "imsg"
    assert target.recipient == "alice@example.com"


def test_router_validates_target_format():
    target = _router().resolve("imsg~alice")
    assert target.scope == "drop"
    assert target.drop_reason == "invalid_target"
    assert "target_format" in (target.detail or "")


def test_router_unknown_bridge_is_invalid():
    target = _router().resolve("nope~someone")
    assert target.scope == "drop"
    assert target.drop_reason == "invalid_target"
    assert "bridge" in (target.detail or "").lower()


def test_router_resolves_unified_and_llm_defaults():
    r = _router()
    unified = r.resolve("unified~team")
    assert unified.scope == "unified" and unified.thread == "team"
    assert r.resolve("llm").scope == "llm"
    assert r.resolve("").scope == "llm"
    assert r.resolve(None).scope == "llm"


@pytest.mark.parametrize("raw", ["unified~", "~target", "imsg~", "garbage"])
def test_router_invalid_addresses_drop(raw):
    target = _router().resolve(raw)
    assert target.scope == "drop"
    assert target.drop_reason == "invalid_target"


# ── Router.decide ────────────────────────────────────────────────────

def test_router_decide_maps_per_scope():
    r = _router()
    env = _env()
    user = r.decide(Copy("k", Target(scope="bridge", bridge="imsg",
                                      recipient="alice@example.com"), env))
    assert user.kind == "user"
    assert user.bridge == "imsg"
    assert user.target == "alice@example.com"
    assert r.decide(Copy("k", r.resolve("llm"), env)).kind == "llm"
    uni = r.decide(Copy("k", r.resolve("unified~team"), env))
    assert uni.kind == "unified" and uni.unified_thread == "team"
    drop = r.decide(Copy("k", r.resolve("nope~x"), env))
    assert drop.kind == "drop"
    assert drop.drop_reason == "invalid_target"


# ── commands.parse ───────────────────────────────────────────────────

@pytest.mark.parametrize("text,expected", [
    ("/unifiedfoo", None),
    ("/unified_extra", None),
    ("/u?x", None),
    ("please /unified help", None),
    ("/unified", ("help", ())),
    ("/unified ?", ("help", ())),
    ("/unified help", ("help", ())),
    ("/u ?", ("help", ())),
    ("/u h", ("help", ())),
    ("/u c Team1", ("create", ("Team1",))),
    ("  /u c Team1 alice  ", ("create", ("Team1", "alice"))),
    ("/unified create team imsg~alice", ("create", ("team", "imsg~alice"))),
    ("/u j team", ("join", ("team",))),
    ("/unified invite imsg~alice", ("invite", ("imsg~alice",))),
    ("/u st", ("status", ())),
])
def test_parse_token_boundary_and_aliases(text, expected):
    cmd = parse(text)
    if expected is None:
        assert cmd is None
    else:
        assert cmd is not None
        assert (cmd.name, cmd.args) == expected
