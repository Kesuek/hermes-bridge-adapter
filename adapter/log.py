"""Logging module (Module 1) — the one logging dock for every adapter module.

Every adapter module emits through this hub instead of writing log files or
calling the stdlib logger directly. The hub stamps the canonical target
``bridgeadapter://<module>`` and fans each record out to its attached sinks:

* ``FileSink`` — plain-text logfile, one line per record:
  ``<iso-ts> Error bridgeadapter://send: failed, wrapper timeout``
* ``JournalSink`` — JSON Lines event journal with ts/level/module/target/
  message/fields (structured, append-only)
* ``StdlibSink`` — bridge into the stdlib ``adapter`` logger so the gateway's
  own log handling and existing tests keep receiving the records

Formatting constraint: ``ModuleLogger`` formats messages with strict
``%``-formatting (a malformed format string with args raises, unlike the
stdlib logger which swallows formatting errors internally). Call sites must
pass matching arguments.

Docking points
--------------
* ``LogSink`` protocol: any object with ``emit(record: LogRecord) -> None``
  can be attached live (``LogModule.add_sink`` / ``remove_sink``).
* ``LogModule.bind(module) -> ModuleLogger``: a module-scoped logger with
  ``debug/info/warn/error`` (``warn``/``warning`` are the same level).
* Per-row trace binding: ``bind_trace(trace_id)`` / ``clear_trace()`` capture
  every record emitted while a trace is bound into a bounded in-memory ring
  (``TRACE_RING_CAP`` lines per trace); ``trace_excerpt(trace_id, limit=40)``
  returns the last ``limit`` lines. Without a bound trace nothing is captured
  and behavior is unchanged.
* Sinks fail soft: an exception in one sink is swallowed so logging can never
  break the calling workflow; remaining sinks still receive the record.

Modules are self-contained: this file imports nothing from the adapter package
(only the standard library) and does not read environment variables or write
to a default file path — wiring sinks is the composition root's job.
"""

from __future__ import annotations

import contextvars
import json
import logging as _stdlib_logging
import os
import re
import threading
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

SCHEME = "bridgeadapter"
LEVELS = ("debug", "info", "warn", "error")
_LEVEL_RANK = {"debug": 10, "info": 20, "warn": 30, "error": 40}
_STDLIB_LEVEL = {
    "debug": _stdlib_logging.DEBUG,
    "info": _stdlib_logging.INFO,
    "warn": _stdlib_logging.WARNING,
    "error": _stdlib_logging.ERROR,
}
_LEVEL_ALIASES = {"warning": "warn"}
_MODULE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")

# Per-row trace binding: while a trace id is bound every log record emitted
# through any hub is also captured into that trace's bounded in-memory ring.
# Bounded on both axes (lines per trace, traces kept) so a long-lived
# process can never grow the capture without limit.
TRACE_RING_CAP = 200
TRACE_MAX = 256

_trace_var: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "bridgeadapter_trace", default=None)
_trace_rings: dict[str, deque[str]] = {}
_trace_lock = threading.Lock()


def bind_trace(trace_id: str | None) -> None:
    """Bind the current context to ``trace_id`` (None clears the binding)."""
    _trace_var.set(str(trace_id) if trace_id else None)


def clear_trace() -> None:
    """Clear the current context's trace binding (row end)."""
    _trace_var.set(None)


def current_trace() -> str | None:
    """The trace id bound in the current context, or None."""
    return _trace_var.get()


def trace_excerpt(trace_id: str, limit: int = 40) -> list[str]:
    """Return the last ``limit`` captured lines of ``trace_id`` (oldest first)."""
    if not trace_id:
        return []
    with _trace_lock:
        ring = _trace_rings.get(trace_id)
        lines = list(ring) if ring is not None else []
    if limit is not None and limit >= 0:
        return lines[-limit:] if limit else []
    return lines


def _capture_trace_line(line: str) -> None:
    """Append one log line to the ring of the trace bound in this context."""
    trace_id = _trace_var.get()
    if not trace_id:
        return
    with _trace_lock:
        ring = _trace_rings.get(trace_id)
        if ring is None:
            if len(_trace_rings) >= TRACE_MAX:
                _trace_rings.pop(next(iter(_trace_rings)))
            ring = deque(maxlen=TRACE_RING_CAP)
            _trace_rings[trace_id] = ring
        ring.append(line)

# Bound-module default: mirror the pre-module channel so the gateway's log
# configuration and caplog assertions keep seeing records during migration.
DEFAULT_LOGGER_NAME = "adapter"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def _normalize_level(level: str) -> str:
    key = _LEVEL_ALIASES.get(str(level).lower(), str(level).lower())
    if key not in _LEVEL_RANK:
        raise ValueError(f"unknown log level: {level!r} (expected one of {LEVELS})")
    return key


def _validate_module(module: str) -> str:
    if not isinstance(module, str) or not _MODULE_RE.match(module):
        raise ValueError(
            f"invalid module name: {module!r} "
            "(lowercase letters, digits, '-' or '_', max 64 chars)"
        )
    return module


def _flatten(text: str) -> str:
    return str(text).replace("\r", " ").replace("\n", " ")


def format_label(level: str, module: str, message: str) -> str:
    """Canonical one-line label: ``Error bridgeadapter://send: <message>``."""
    lvl = _normalize_level(level)
    mod = _validate_module(module)
    return f"{lvl.capitalize()} {SCHEME}://{mod}: {_flatten(message)}"


@dataclass(frozen=True)
class LogRecord:
    """One log event crossing the logging module's boundary."""

    level: str
    module: str
    message: str
    ts: str = ""
    fields: dict[str, Any] = field(default_factory=dict)

    @property
    def target(self) -> str:
        return f"{SCHEME}://{self.module}"

    @property
    def label(self) -> str:
        return f"{self.level.capitalize()} {self.target}: {_flatten(self.message)}"


@runtime_checkable
class LogSink(Protocol):
    def emit(self, record: LogRecord) -> None: ...


class ModuleLogger:
    """Module-bound logger — the docking point each module holds onto."""

    def __init__(self, hub: "LogModule", module: str):
        self._hub = hub
        self.module = module

    def log(self, level: str, message: str, *args: Any, **fields: Any) -> None:
        if args:
            message = message % args
        self._hub.emit(level, self.module, message, **fields)

    def debug(self, message: str, *args: Any, **fields: Any) -> None:
        self.log("debug", message, *args, **fields)

    def info(self, message: str, *args: Any, **fields: Any) -> None:
        self.log("info", message, *args, **fields)

    def warn(self, message: str, *args: Any, **fields: Any) -> None:
        self.log("warn", message, *args, **fields)

    def warning(self, message: str, *args: Any, **fields: Any) -> None:
        self.log("warn", message, *args, **fields)

    def error(self, message: str, *args: Any, **fields: Any) -> None:
        self.log("error", message, *args, **fields)


class LogModule:
    """Logging hub: attaches sinks, validates records, fans them out fail-soft."""

    def __init__(self, sinks: list[LogSink] | tuple[LogSink, ...] = (), min_level: str = "debug"):
        self._sinks: list[LogSink] = list(sinks)
        self._lock = threading.Lock()
        self._min_rank = _LEVEL_RANK[_normalize_level(min_level)]

    def add_sink(self, sink: LogSink) -> None:
        with self._lock:
            if sink not in self._sinks:
                self._sinks.append(sink)

    def remove_sink(self, sink: LogSink) -> None:
        with self._lock:
            if sink in self._sinks:
                self._sinks.remove(sink)

    def sinks(self) -> tuple[LogSink, ...]:
        with self._lock:
            return tuple(self._sinks)

    def bind(self, module: str) -> ModuleLogger:
        return ModuleLogger(self, _validate_module(module))

    def emit(self, level: str, module: str, message: str, /, **fields: Any) -> None:
        lvl = _normalize_level(level)
        if _LEVEL_RANK[lvl] < self._min_rank:
            return
        record = LogRecord(
            level=lvl,
            module=_validate_module(module),
            message=str(message),
            ts=_utc_now_iso(),
            fields=dict(fields),
        )
        if lvl != "debug":
            _capture_trace_line(f"{record.ts} {record.label}")
        with self._lock:
            snapshot = tuple(self._sinks)
        for sink in snapshot:
            try:
                sink.emit(record)
            except Exception:  # noqa: BLE001 - logging must never break a workflow
                continue


class StdlibSink:
    """Bridge into the stdlib ``adapter`` logger (gateway logs + tests)."""

    def __init__(self, logger_name: str = DEFAULT_LOGGER_NAME):
        self.logger = _stdlib_logging.getLogger(logger_name)

    def emit(self, record: LogRecord) -> None:
        self.logger.log(
            _STDLIB_LEVEL[record.level],
            "%s",
            record.label,
            extra={
                "bridge_module": record.module,
                "bridge_target": record.target,
                "bridge_fields": record.fields,
            },
        )


class FileSink:
    """Append-only plain-text logfile; one ``<ts> <label>`` line per record."""

    def __init__(self, path: str | os.PathLike, min_level: str = "debug"):
        self.path = Path(path)
        self._min_rank = _LEVEL_RANK[_normalize_level(min_level)]
        self._lock = threading.Lock()

    def emit(self, record: LogRecord) -> None:
        if _LEVEL_RANK[record.level] < self._min_rank:
            return
        line = f"{record.ts} {record.label}"
        with self._lock:
            parent = self.path.parent
            if not parent.exists():
                os.makedirs(parent, mode=0o700, exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")


class JournalSink:
    """Append-only JSON Lines event journal (structured, one object per line)."""

    def __init__(self, path: str | os.PathLike, min_level: str = "debug"):
        self.path = Path(path)
        self._min_rank = _LEVEL_RANK[_normalize_level(min_level)]
        self._lock = threading.Lock()

    def emit(self, record: LogRecord) -> None:
        if _LEVEL_RANK[record.level] < self._min_rank:
            return
        row = {
            "ts": record.ts,
            "level": record.level,
            "module": record.module,
            "target": record.target,
            "message": record.message,
            "fields": record.fields,
        }
        line = json.dumps(row, ensure_ascii=False, default=str)
        with self._lock:
            parent = self.path.parent
            if not parent.exists():
                os.makedirs(parent, mode=0o700, exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")


_default_hub: LogModule | None = None
_default_lock = threading.Lock()


def default_hub() -> LogModule:
    """Process-wide default hub (stdlib bridge attached)."""
    global _default_hub
    with _default_lock:
        if _default_hub is None:
            _default_hub = LogModule(sinks=[StdlibSink()])
        return _default_hub


def get_logger(module: str) -> ModuleLogger:
    """Docking helper: a module-scoped logger on the process-wide default hub."""
    return default_hub().bind(module)
