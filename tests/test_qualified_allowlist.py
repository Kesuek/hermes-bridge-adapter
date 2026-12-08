"""T-180/T-182: bridge-qualified allowlist identities (``<bridge>~<sender>``).

T-180 introduced the qualified sender id on every inbound ``SessionSource``
(``user_id = <bridge>~<sender>``) so per-bridge authorization became possible.

T-182 (teknium review on PR #165859) aligned the plugin matcher with the
core gateway gate (``authz_mixin._principal_matches_allowlist``): a
QUALIFIED entry authorizes only the identical qualified id on that
bridge; only a BARE entry keeps the legacy tolerance and matches its
sender on any bridge. Callers pass ``_qualified_user_id(bridge, sender)``.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeConfig, _qualified_user_id  # noqa: E402


def _bridge(allowed: str = "", allow_all: str = "false") -> BridgeConfig:
    return BridgeConfig("mail", {"allowed_users": allowed, "allow_all": allow_all})


# --- _qualified_user_id -----------------------------------------------------

def test_qualified_user_id_prefixes_bridge():
    assert _qualified_user_id("mail", "sender@example.com") == "mail~sender@example.com"
    assert _qualified_user_id("imsg", "user@example.com") == "imsg~user@example.com"


def test_qualified_user_id_is_idempotent():
    with_prefix = "mail~sender@example.com"
    assert _qualified_user_id("mail", with_prefix) == with_prefix
    assert _qualified_user_id("imsg", with_prefix) == with_prefix


def test_qualified_user_id_handles_empty():
    assert _qualified_user_id("", "sender@example.com") == "sender@example.com"
    assert _qualified_user_id("mail", "") == ""


# --- BridgeConfig.is_user_allowed: exact-qualified (T-182) ------------------

def test_qualified_entry_matches_identical_qualified_id():
    assert _bridge("mail~sender@example.com").is_user_allowed("mail~sender@example.com")


def test_qualified_entry_does_NOT_match_bare_id():
    # T-182: a qualified entry binds its sender to its own bridge; callers
    # must pass the qualified form (the /unified gate does).
    assert not _bridge("mail~sender@example.com").is_user_allowed("sender@example.com")


def test_qualified_entry_is_bridge_scoped():
    # A qualified entry on another bridge must NOT authorize this bridge's
    # sender (the cross-bridge leak the review flagged).
    assert not _bridge("imsg~sender@example.com").is_user_allowed("mail~sender@example.com")


def test_bare_entry_matches_qualified_id():
    # Legacy tolerance: pre-T-180 bare lists keep working — a bare entry
    # matches its sender on ANY bridge.
    assert _bridge("sender@example.com").is_user_allowed("mail~sender@example.com")


def test_bare_entry_matches_bare_sender():
    assert _bridge("sender@example.com").is_user_allowed("sender@example.com")


def test_per_bridge_entries_coexist():
    allowed = "mail~sender@example.com,imsg~user@example.com,a2a~NODE1"
    cfg = _bridge(allowed)
    assert cfg.is_user_allowed("mail~sender@example.com")
    assert cfg.is_user_allowed("imsg~user@example.com")
    assert cfg.is_user_allowed("a2a~NODE1")


def test_unknown_sender_denied():
    cfg = _bridge("mail~sender@example.com")
    assert not cfg.is_user_allowed("mail~stranger@example.com")
    assert not cfg.is_user_allowed("stranger@example.com")


def test_allow_all_still_wins():
    assert _bridge("", "true").is_user_allowed("mail~anyone@example.com")


def test_empty_allowlist_denies():
    assert not _bridge("").is_user_allowed("mail~sender@example.com")


def test_empty_candidate_denied():
    assert not _bridge("mail~sender@example.com").is_user_allowed("")
