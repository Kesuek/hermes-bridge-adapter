"""iowap node-cli resolution + fail-loud relay stage submit.

Repo-side counterpart of the deployed a2a-wrapper's relay transport (the
wrapper itself is node-specific and lives outside this repo). Historically
the wrapper hardcoded ``NODE_CLI`` to the pre-rename venv binary; when
it was renamed to ``iowap-cli``, every relay task submit
died as FileNotFoundError — logged "(retryable)" but never retried, while
the sent.log row already claimed delivery (live finding 2026-12-08).
This module owns the three reusable pieces:

- ``resolve_node_cli()`` — the source chain ``A2A_NODE_CLI`` env ->
  ``~/.relay/node.yaml`` ``node_cli_path`` -> the legacy default, with the
  winner's provenance so wrappers can log which source fed the transport;
- ``submit_stage()`` — the ``node_cli task submit --stage ...`` runner with
  a bounded, self-healing retry backoff (re-resolves the CLI path per
  attempt, so a fix landing in env/node.yaml mid-run is picked up);
- ``stamp_delivery()`` — sent-record accounting so a sent.log row can
  never claim delivery for a failed submit ("delivered" only for a
  confirmed rc=0; the sent.log-row-only case was the fraud point).

Retry loop-risk note: a failed submit generates NO inbound traffic — the
peer's answer arrives through the request path, guarded by reply_to loop
guards — so retries cannot echo. The residual hazard is a duplicate relay
task when a submit actually took effect but reported failure (or timed
out); timeouts are therefore never retried, other failures are retried a
bounded number of times only.

stdlib-only by contract: every wrapper (including the a2a wrapper on the
system interpreter via systemd) must be able to import this module.
"""

import json
import logging
import os
import re
import subprocess
import time
from pathlib import Path
from typing import Callable, Mapping

logger = logging.getLogger("hermes_bridge_sdk")

ENV_NODE_CLI = "A2A_NODE_CLI"
ENV_CALLBACK_RETRIES = "A2A_CALLBACK_RETRIES"  # extra attempts after the first (default 2)
ENV_CALLBACK_BACKOFF = "A2A_CALLBACK_BACKOFF"  # csv seconds between attempts (default "2,8")

#: flat key under the relay node config that names the CLI binary
NODE_YAML_KEY = "node_cli_path"

#: default location of the relay node config (iowap node.yaml)
DEFAULT_NODE_YAML = Path.home() / ".relay" / "node.yaml"

#: the pre-rename hardcoded default — last resort only (stale-binary trap)
# The pre-rename fallback binary (a personal venv path) never belonged in
# a public tree — the chain ends at node.yaml; without env or node.yaml
# the resolution returns an EMPTY path and submit fails loud.
LEGACY_NODE_CLI = ""

DEFAULT_SUBMIT_TIMEOUT = 20.0
DEFAULT_RETRIES = 2
DEFAULT_BACKOFF = (2.0, 8.0)

#: Injectable sleep seam for the retry backoff. ``submit_stage`` sleeps
#: through THIS binding, so tests patch ``hermes_bridge_sdk.node_cli._sleep``
#: — never ``time.sleep`` on the module-attr path: that patches the SHARED
#: stdlib ``time`` object, and any other thread's sleeps during the patch
#: window leak into the test's recorder (full-suite flake).
_sleep = time.sleep

#: delivery accounting vocabulary (stamp_delivery / _maybe_task_callback
#: counterparts in wrappers)
DELIVERED_OK = "delivered"
DELIVERED_FAILED = "failed"
DELIVERED_SKIPPED = "skipped"

_NODE_YAML_VALUE_RE = re.compile(
    # column 0 only — the relay writes the key at top level; a nested
    # same-name key inside a capability block must not win. The gap
    # classes are spaces/tabs ONLY: `\s*` would jump the newline and
    # answer from the NEXT line when the key has no same-line value.
    rf"^{re.escape(NODE_YAML_KEY)}[ \t]*:[ \t]*(.+?)[ \t]*$", re.MULTILINE
)


def _parse_node_yaml_cli(text: str) -> str:
    """Extract the ``node_cli_path`` value from a node.yaml document.

    Deliberately NOT a real YAML parser (the SDK stays stdlib-only): the
    relay writes this as a single flat top-level key, so a tolerant
    first-match fetch of the exact key is enough. Returns "" when the
    document does not answer. Quoted values lose their quotes; an inline
    comment outside quotes is dropped.
    """
    m = _NODE_YAML_VALUE_RE.search(text or "")
    if not m:
        return ""
    value = m.group(1).strip()
    # strip an inline comment that sits OUTSIDE the quotes
    if value and value[0] in "\"'":
        quote = value[0]
        end = value.find(quote, 1)
        if end == -1:
            return ""  # unterminated quote -> unusable
        raw_rest = value[end + 1:]
        rest = raw_rest.strip()
        if rest and not (raw_rest[0] in " \t" and rest.startswith("#")):
            return ""  # trailing junk after the quoted scalar -> corrupt
        return value[1:end]
    # unquoted: everything up to ' #' is the value
    value = value.split(" #", 1)[0].strip()
    if not value:
        return ""
    # YAML scalar typing: an unquoted null/bool scalar is NOT a path token
    if value.lower() in {"null", "~", "true", "false", "yes", "no",
                         "on", "off"}:
        return ""
    if value.replace(".", "", 1).replace("+", "", 1).replace("-", "", 1) \
            .isdigit():
        return ""  # numeric YAML scalar, not a path token
    # A binary reference is a single token: an absolute path (``/...``), a
    # home-relative path (``~/...``), a relative path (``./bin/...``) or a
    # plain executable NAME resolved via PATH (``iowap-cli``). Anything with
    # whitespace or leftover broken-YAML structure ('[', '{', '-') is
    # corrupt content, not a path — fall through loudly instead of guessing.
    if any(ch.isspace() for ch in value):
        return ""
    if value[0] in "[{" or value.startswith("-"):
        return ""
    return value


def resolve_node_cli(
    env: Mapping | None = None,
    node_yaml: Path | str | None = None,
) -> tuple[str, str]:
    """Resolve the iowap node-cli path; return ``(path, source)``.

    Source chain (first non-empty wins):
      1. ``A2A_NODE_CLI`` env (ops lever, systemd unit)             -> "env"
      2. ``~/.relay/node.yaml`` ``node_cli_path`` (relay-written)   -> "node_yaml"
      3. nothing (no env, no node.yaml, legacy default removed)     -> "none"

    Tolerant by design: a missing node.yaml, a corrupt document or a key
    without a usable value all fall through to the next source — the
    resolution must never break wrapper startup. Callers log the returned
    provenance at startup; an empty path means unresolved and the next
    submit fails loud (set ``A2A_NODE_CLI`` or write ``node.yaml``).

    ``node_yaml=None`` uses :data:`DEFAULT_NODE_YAML`; tests pass an
    explicit path.
    """
    env = os.environ if env is None else env
    value = str(env.get(ENV_NODE_CLI) or "").strip()
    if value:
        return value, "env"

    path = Path(node_yaml) if node_yaml is not None else DEFAULT_NODE_YAML
    try:
        text = path.read_text("utf-8") if path.is_file() else ""
    except (OSError, ValueError) as e:  # OSError + UnicodeDecodeError subclass
        logger.warning("node.yaml read failed (%s): %s — skipping node_yaml source", path, e)
        text = ""
    cli = _parse_node_yaml_cli(text)
    if cli:
        # a ``~/...`` value is the relay writer's home-relative shorthand:
        # expand it against the process HOME (the stored value stays as
        # written); relative paths are resolved against the process cwd at
        # submit time and bare names via PATH
        if cli.startswith("~"):
            cli = os.path.expanduser(cli)
        return cli, "node_yaml"

    return LEGACY_NODE_CLI, "none"


def submit_stage(
    cap: str,
    payload: dict,
    owner: str,
    node_cli: str | None = None,
    resolver: Callable[..., tuple[str, str]] | None = None,
    timeout: float = DEFAULT_SUBMIT_TIMEOUT,
    attempts: int | None = None,
    backoff: tuple | None = None,
    env: Mapping | None = None,
) -> tuple[bool, str]:
    """Run ``<node_cli> task submit --stage <cap>:<json> --owner <owner>``.

    Returns ``(ok, detail)`` where ok is True ONLY for a confirmed
    returncode 0; detail is a human-readable failure reason ("" on
    success). This is the fail-loud primitive behind the wrapper's
    task-callback transport: the caller accounts the outcome (never
    writing a "delivered" sent-log row without it), so a dead transport
    can no longer masquerade as delivery.

    Bounded, self-healing retry (no loop risk — a failed submit emits no
    inbound traffic, see module docstring): when ``resolver`` is given it
    runs BEFORE EVERY attempt, so a binary rename fixed via env or
    node.yaml mid-run is picked up by the next attempt instead of
    retrying the same stale path. Timeouts are never retried (submit
    state unknown — a duplicate task is worse than one loud loss).

    Knobs (env): ``A2A_CALLBACK_RETRIES`` — extra attempts after the
    first (default 2, so 3 total); ``A2A_CALLBACK_BACKOFF`` — csv seconds
    slept between attempts, consumed in order (default "2,8"; the last
    entry repeats for further gaps). ``attempts``/``backoff`` params
    override the env knobs (tests).
    """
    env = os.environ if env is None else env
    if attempts is None:
        try:
            attempts = 1 + max(0, int(str(env.get(ENV_CALLBACK_RETRIES, DEFAULT_RETRIES)).strip() or DEFAULT_RETRIES))
        except ValueError:
            attempts = 1 + DEFAULT_RETRIES
    if attempts < 1:
        attempts = 1
    if backoff is None:
        try:
            parts = str(env.get(ENV_CALLBACK_BACKOFF, "")).strip()
            backoff = tuple(float(p) for p in parts.split(",") if p.strip()) if parts else DEFAULT_BACKOFF
        except ValueError:
            backoff = DEFAULT_BACKOFF
    if not backoff:
        backoff = (0.0,)

    payload_json = json.dumps(payload)
    detail = "no attempt made"
    for attempt in range(1, attempts + 1):
        if resolver is not None:
            node_cli, _source = resolver(env=env)
        if not node_cli:
            detail = "no node_cli available (empty resolution)"
            return False, detail  # nothing to retry against
        argv = [node_cli, "task", "submit", "--stage", f"{cap}:{payload_json}", "--owner", owner]
        try:
            r = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            # submit state unknown -> never retry (duplicate task risk)
            return False, f"submit timed out after {timeout}s (state unknown — no retry)"
        except (FileNotFoundError, OSError) as e:
            detail = f"binary not found/failed ({node_cli}): {e}"
        else:
            if r.returncode == 0:
                return True, ""
            tail = (r.stderr or "")[-200:] or (r.stdout or "")[-200:]
            detail = f"rc={r.returncode} stderr/stdout: {tail}".rstrip()
        if attempt < attempts:
            wait = backoff[min(attempt - 1, len(backoff) - 1)]
            _sleep(max(0.0, wait))
    return False, detail


def stamp_delivery(record: dict, status: str, detail: str | None = None) -> dict:
    """Stamp the sent.log record with honest delivery accounting IN PLACE.

    The sent.log row must be written only AFTER the transport outcome is
    known — the 2026-12-08 fraud point was a row written before the relay
    submit, so a dead transport still left a "Delivered …" row. Stamps:

      delivered   true  -> the submit returned rc=0 (confirmed handoff)
      delivered   false -> the submit failed; ``delivery_error`` carries
                           the reason (wrapper adds the peer target too)
      delivered   null  -> no transport attempt (probe, or callback
                           disabled / refused guards); optional
                           ``delivery_note`` says why

    Returns the same record for chaining. Additive keys only: existing
    sent.log readers (line/grep consumers) keep working.
    """
    if status == DELIVERED_OK:
        record["delivered"] = True
    elif status == DELIVERED_FAILED:
        record["delivered"] = False
        record["delivery_error"] = detail or "unknown"
    else:
        record["delivered"] = None
        if detail:
            record["delivery_note"] = detail
    return record
