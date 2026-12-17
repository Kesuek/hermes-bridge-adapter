"""Rules module — inbound shaping rules and mention gating (pattern cache).

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import re
from .config import _WARNED_BAD_PATTERNS, DEFAULT_MENTION_PATTERNS, _parse_list_option
from .contracts import GateDecision
from .log import get_logger

_log = get_logger("rules")


class Rules:
    """Rules — see module docstring."""

    def __init__(self, host):
        self._host = host

    def apply(self, envelope) -> GateDecision:
        """Apply manifest inbound rules to one envelope (typed field slice)."""
        drop_reason, text = self._apply_fields(
            envelope.bridge, envelope.text, envelope.sender,
            list(envelope.attachments or ()),
        )
        if drop_reason:
            return GateDecision(drop_reason=drop_reason)
        return GateDecision(text=text)

    def _apply_fields(self, bridge: str, text: str, sender: str,
                      attachments) -> tuple[str | None, str]:
        manifest = self._host._manifests.get(bridge)
        rules = getattr(manifest, "inbound_rules", None) if manifest else None
        if not rules:
            return None, text
        marker = rules.get("echo_marker")
        if marker and text.strip().startswith(marker):
            payload = text.strip()[len(marker):].strip()
            if not payload:
                return "echo_marker_empty", text
            text = payload
        empty_from = rules.get("drop_empty_from")
        if (
            empty_from
            and getattr(manifest, "service", None) == empty_from
            and not text.strip()
            and not attachments
        ):
            return "echo_ack_dropped", text
        own_senders = rules.get("drop_own_sender")
        if own_senders:
            sender = str(sender or "").strip()
            if sender and sender in own_senders:
                return "echo_own_sender", text
        return None, text

    def _apply_inbound_rules(
        self, bridge: str, data: dict, text: str
    ) -> tuple[str | None, str]:
        """Apply the manifest's ``inbound_rules``. Drop-only.

        Returns ``(drop_reason, effective_text)``: a reason string when the
        message must be dropped (caller unlinks the inbox file and writes
        the receipt), or ``None`` when it flows on. ``effective_text`` is
        the possibly marker-stripped text to use downstream.

        Rules (all fail-closed — a wrong rule deletes messages, it never
        grants anything):
        - ``echo_marker``: text starting with the marker is an echo copy of
          a previously piped message. Empty payload → drop
          (``echo_marker_empty``); real payload → marker stripped, flows on.
        - ``drop_empty_from``: a pure-ack turn (empty text, no attachments)
          from the declared service → drop (``echo_ack_dropped``). Media-only
          messages (empty text + attachments) pass untouched.
        - ``drop_own_sender``: a message whose raw sender id is in the
          declared own-identity list → drop (``echo_own_sender``).

        No authorization rule exists here by design (trust boundary:
        a wrapper may only narrow its own stream; the gateway gates decide
        what is authorized).
        """
        return self._apply_fields(
            bridge, text, str(data.get("sender", "") or ""),
            data.get("attachments"),
        )



class Mentions:
    """Mentions — see module docstring."""

    def __init__(self, host):
        self._host = host

    def _is_mentioned(self, text: str, bridge: str = "") -> bool:
        """Check if the agent is mentioned, using bridge-specific patterns if available."""
        if not text:
            return False
        bc = self._host._bridge_configs.get(bridge) if bridge else None
        if bc and bc.mention_patterns:
            patterns = self._host._compile_mention_patterns(bc.mention_patterns)
        else:
            patterns = self._host._compile_mention_patterns(None)
        return any(p.search(text) for p in patterns)

    @staticmethod
    def _compile_mention_patterns(raw) -> list[re.Pattern]:
        if raw is None or not isinstance(raw, (str, list, tuple)):
            patterns = list(DEFAULT_MENTION_PATTERNS)
        else:
            patterns = _parse_list_option(raw)
        compiled = []
        for p in patterns:
            try:
                compiled.append(re.compile(p, re.IGNORECASE))
            except re.error as exc:
                # One bad pattern must not abort polling for every bridge.
                if p not in _WARNED_BAD_PATTERNS:
                    _WARNED_BAD_PATTERNS.add(p)
                    _log.warning("Ignoring invalid mention pattern %r: %s", p, exc)
        return compiled

