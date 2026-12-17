"""Address fan-out, unified authorship and author-prefix regressions (R01/R15).

Forwarding in a unified thread is a pure address match: every member address
except the exact originating address receives a new envelope authored by the
unified module carrying exactly one ``<author_label> wrote: <text>`` prefix.
"""
import asyncio
import json
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests"), str(ROOT / "wrappers")]
import test_funnel as f
from adapter.contracts import Envelope
from adapter.unified import UnifiedStore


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


class _Host:
    def __init__(self, threads, *, usernames=None, lookup=None):
        self._unified_threads = threads
        self._usernames = dict(usernames or {})
        self._lookup = lookup

    def _lookup_identity(self, bridge, user):
        if self._lookup is not None:
            return self._lookup(bridge, user)
        return user, False


def _store(threads, *, usernames=None, lookup=None):
    host = _Host(threads, usernames=usernames, lookup=lookup)
    store = UnifiedStore(host)
    host._unified_threads = dict(threads)
    return store


def _two_address_thread():
    return {"name": "team", "members": {
        "imsg:u1": {
            "bridge": "imsg", "chat_id": "u1", "user_id": "u1",
            "addresses": [
                {"bridge": "imsg", "chat_id": "u1", "user_id": "u1"},
                {"bridge": "talk", "chat_id": "u2", "user_id": "u2"},
            ],
        },
    }}


def _targets(copies):
    return {(c.target.bridge, c.target.recipient) for c in copies}


def _recipient_thread(*addresses):
    members = {}
    for mb, mc, mu in addresses:
        members[f"{mb}:{mc}"] = {"bridge": mb, "chat_id": mc, "user_id": mu}
    return {"name": "team", "members": members}


def test_r01_sender_gets_copy_on_own_second_address():
    threads = {"team": _two_address_thread()}
    lookup = lambda b, u: ("u1", True) if (b, u) in (
        ("imsg", "u1"), ("talk", "u2")) else (u, False)
    store = _store(threads, lookup=lookup)

    copies = store.expand("team", "imsg~u1", origin_chat_id="u1", text="hi")
    assert _targets(copies) == {("talk", "u2")}
    reverse = store.expand("team", "talk~u2", origin_chat_id="u2", text="hi")
    assert _targets(reverse) == {("imsg", "u1")}


def test_r01_behaviour_independent_of_canonical_equals_raw():
    raw_hit = _store(
        {"team": _two_address_thread()},
        lookup=lambda b, u: (u, True),
    )
    foreign = _store(
        {"team": _two_address_thread()},
        lookup=lambda b, u: ("alice", True),
    )
    a = raw_hit.expand("team", "imsg~u1", origin_chat_id="u1", text="hi")
    b = foreign.expand("team", "imsg~u1", origin_chat_id="u1", text="hi")
    assert _targets(a) == _targets(b)
    assert [c.envelope.text for c in a] == [c.envelope.text for c in b]


def test_r01_multi_address_member_partial_skip():
    thread = {"name": "team", "members": {
        "imsg:u1": {
            "bridge": "imsg", "chat_id": "u1", "user_id": "u1",
            "addresses": [
                {"bridge": "imsg", "chat_id": "u1", "user_id": "u1"},
                {"bridge": "talk", "chat_id": "u2", "user_id": "u2"},
                {"bridge": "talk", "chat_id": "u3", "user_id": "u3"},
            ],
        },
    }}
    store = _store({"team": thread})
    copies = store.expand("team", "imsg~u1", origin_chat_id="u1", text="hi")
    assert _targets(copies) == {("talk", "u2"), ("talk", "u3")}


def test_forward_is_new_unified_author_message():
    thread = _recipient_thread(("imsg", "u1", "u1"), ("talk", "t1", "u2"),
                               ("talk", "t2", "u3"))
    store = _store(
        {"team": thread},
        usernames={"u1": "Alice"},
        lookup=lambda b, u: ("u1", True) if u == "u1" else (u, False),
    )
    original = Envelope(id="orig-1", origin="bridge", bridge="imsg",
                        sender="imsg~u1", text="hello")
    copies = store.expand("team", "imsg~u1", origin_chat_id="u1", text="hello",
                          envelope=original)
    assert len(copies) == 2
    for copy in copies:
        env = copy.envelope
        assert env is not original
        assert env.id and env.id != "orig-1"
        assert env.origin == "unified"
        assert env.sender == "unified~team"
        assert env.sender_name == "team"
        assert env.thread_id == "team"
        assert env.text == "Alice wrote: hello"
    assert copies[0].envelope.id != copies[1].envelope.id


def test_forward_unnamed_sender_uses_address_label():
    thread = _recipient_thread(("talk", "bobroom", "bob"),
                               ("imsg", "u1", "u1"))
    store = _store({"team": thread})
    copies = store.expand("team", "talk~bob", origin_chat_id="bobroom",
                          text="hello")
    assert len(copies) == 1
    assert copies[0].target.bridge == "imsg"
    assert copies[0].envelope.text == "talk~bobroom wrote: hello"


def _outbox(a, bridge):
    d = a._bridge_dir / "outbox" / bridge
    if not d.exists():
        return []
    return [json.loads(p.read_text(encoding="utf-8"))
            for p in sorted(d.glob("*.json"))]


def test_forward_text_single_author_prefix(tmp_path):
    a = f._make_adapter(tmp_path)
    a._identity_map = {"alice": {"wrappers": {"imsg": "u1"},
                                 "aliases": ["u1"]}}
    a._usernames = {"alice": "Alice"}
    a._unified_threads["team"] = {
        "name": "team", "mode": "participant",
        "members": {
            "imsg:u1": {"bridge": "imsg", "chat_id": "u1", "user_id": "u1"},
            "talk:t1": {"bridge": "talk", "chat_id": "t1", "user_id": "u2"},
            "llm:llm": {"bridge": "llm", "chat_id": "llm", "user_id": "llm"},
        },
    }
    st = a._adaptive_state("team")
    st["state"] = "digesting"
    st["digest_until"] = time.time() + 60
    st["cooldown_until"] = 0.0
    failed = asyncio.run(a._relay_to_other_members(
        "team", "imsg", "Alice", "hello",
        sender_identity="imsg~u1", origin_chat_id="u1"))
    assert failed is False

    talk = _outbox(a, "talk")
    assert len(talk) == 1
    assert talk[0]["text"] == "Alice wrote: hello"
    assert talk[0]["text"].count("Alice wrote: ") == 1

    buffer = a._adaptive_state("team")["buffer"]
    entries = [e for e in buffer if e.get("text") == "Alice wrote: hello"]
    assert len(entries) == 1
    assert entries[0]["sender"] == "unified~team"
    p = a._buffer_profile_frequency("imsg")
    rendered, _ = a._buffer_render(st, p, peer="team")
    assert "[unified~team] Alice wrote: hello" in rendered
    assert "[Alice] [Alice]" not in rendered


def test_cron_forward_uses_unified_author_and_cron_label(tmp_path):
    thread = _recipient_thread(("imsg", "alice@example.com",
                                "alice@example.com"),
                               ("talk", "t1", "u2"))
    store = _store({"team": thread})
    copies = store.expand("team", "cron", text="scheduled ping", label="cron")
    assert len(copies) == 2
    for copy in copies:
        assert copy.envelope.origin == "unified"
        assert copy.envelope.sender == "unified~team"
        assert copy.envelope.text == "cron wrote: scheduled ping"

    a = f._make_adapter(tmp_path)
    f._seed_thread(a, mode="participant")
    a._unified_threads["team"]["members"] = {
        "imsg:u1": {"bridge": "imsg", "chat_id": "u1", "user_id": "u1"},
        "talk:t1": {"bridge": "talk", "chat_id": "t1", "user_id": "u2"},
    }
    res = asyncio.run(__import__("adapter.standalone", fromlist=["Standalone"])
                      .Standalone(a).deliver("unified~team", "hello"))
    assert res.get("success") is True and res.get("delivered") == 2
    talk = _outbox(a, "talk")
    assert len(talk) == 1
    assert talk[0]["text"] == "cron wrote: hello"


def test_r15_system_vs_person_disjoint():
    member = {"bridge": "talk", "chat_id": "t9", "user_id": "cccc",
              "person": "cron"}
    thread = {"name": "team", "members": {"talk:t9": member}}
    store = _store({"team": thread})
    copies = store.expand("team", "cron", text="hello", label="cron")
    assert _targets(copies) == {("talk", "t9")}
    assert copies[0].envelope.text == "cron wrote: hello"

    tokens = store._member_tokens(member)
    assert "person:cron" in tokens
    assert "system:cron" not in tokens
    assert "addr:talk~t9" in tokens
    assert store._sender_tokens("cron") == {"system:cron"}
    assert not (store._sender_tokens("cron") & tokens)
