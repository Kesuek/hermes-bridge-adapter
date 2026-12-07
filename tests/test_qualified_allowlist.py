"""T-180: bridge-qualified allowlist identities (``<bridge>~<sender>``).

Before T-180 every inbound ``SessionSource`` carried the bare sender id
(``ronny@rpon.eu``) while ``chat_id`` was already bridge-qualified
(``mail~ronny@rpon.eu``). The gateway allowlist matcher compares ``user_id``
only, so prefixed allowlist entries (``mail~ronny@rpon.eu``,
``imsg~ronny.pietschke@icloud.com``) could never match and per-bridge
authorization was impossible. These tests pin the qualified sender id and the
tolerant entry matching used during migration.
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
    assert _qualified_user_id("mail", "ronny@rpon.eu") == "mail~ronny@rpon.eu"
    assert _qualified_user_id("imsg", "ronny.pietschke@icloud.com") == "imsg~ronny.pietschke@icloud.com"


def test_qualified_user_id_is_idempotent():
    with_prefix = "mail~ronny@rpon.eu"
    assert _qualified_user_id("mail", with_prefix) == with_prefix
    assert _qualified_user_id("imsg", with_prefix) == with_prefix


def test_qualified_user_id_handles_empty():
    assert _qualified_user_id("", "ronny@rpon.eu") == "ronny@rpon.eu"
    assert _qualified_user_id("mail", "") == ""


# --- BridgeConfig.is_user_allowed: qualified <-> bare tolerance --------------

def test_qualified_entry_matches_qualified_id():
    assert _bridge("mail~ronny@rpon.eu").is_user_allowed("mail~ronny@rpon.eu")


def test_qualified_entry_matches_bare_id():
    # Migration tolerance: a qualified entry still authorizes the bare sender
    # (e.g. the /unified command gate passes the raw sender).
    assert _bridge("mail~ronny@rpon.eu").is_user_allowed("ronny@rpon.eu")


def test_bare_entry_matches_qualified_id():
    # Old lists (pre-T-180) keep working after the sender id got qualified.
    assert _bridge("ronny@rpon.eu").is_user_allowed("mail~ronny@rpon.eu")


def test_per_bridge_entries_coexist():
    allowed = "mail~ronny@rpon.eu,imsg~ronny.pietschke@icloud.com,a2a~E4W3CBWQ"
    cfg = _bridge(allowed)
    assert cfg.is_user_allowed("mail~ronny@rpon.eu")
    assert cfg.is_user_allowed("imsg~ronny.pietschke@icloud.com")
    assert cfg.is_user_allowed("a2a~E4W3CBWQ")


def test_unknown_sender_denied():
    cfg = _bridge("mail~ronny@rpon.eu")
    assert not cfg.is_user_allowed("mail~stranger@example.com")
    assert not cfg.is_user_allowed("stranger@example.com")


def test_allow_all_still_wins():
    assert _bridge("", "true").is_user_allowed("mail~anyone@example.com")


def test_empty_allowlist_denies():
    assert not _bridge("").is_user_allowed("mail~ronny@rpon.eu")
