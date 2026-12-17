"""External conformance: event types import from the leaf event module."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


def test_pipeline_and_buffers_use_event_types_from_event_module():
    from gateway.platforms.event import MessageEvent, MessageType
    from adapter import buffers, pipeline

    assert pipeline.MessageEvent is MessageEvent
    assert pipeline.MessageType is MessageType
    assert buffers.MessageEvent is MessageEvent
    assert buffers.MessageType is MessageType
