"""Tests for the logging module (adapters/log.py) — Module 1.

Contract under test: every module logs through the hub, the hub stamps the
canonical target ``bridgeadapter://<module>`` and fans the record out to
sinks (logfile / JSONL journal / stdlib bridge). Sinks fail soft.
"""

import json
import logging
import threading

import pytest

from adapter.log import (
    FileSink,
    JournalSink,
    LogModule,
    LogRecord,
    StdlibSink,
    format_label,
    get_logger,
)


class _Capture:
    def __init__(self):
        self.records = []

    def emit(self, record):
        self.records.append(record)


# ── record / label contract ────────────────────────────────────────────


def test_label_matches_canonical_format():
    rec = LogRecord(
        level="error", module="send", message="failed, wrapper timeout", ts="",
    )
    assert rec.target == "bridgeadapter://send"
    assert rec.label == "Error bridgeadapter://send: failed, wrapper timeout"


def test_format_label_levels():
    assert format_label("debug", "buffer", "tick") == "Debug bridgeadapter://buffer: tick"
    assert format_label("info", "poll", "started") == "Info bridgeadapter://poll: started"
    assert format_label("warn", "send", "slow") == "Warn bridgeadapter://send: slow"
    assert format_label("error", "send", "boom") == "Error bridgeadapter://send: boom"


def test_format_label_flattens_newlines():
    assert format_label("error", "send", "line1\nline2") == (
        "Error bridgeadapter://send: line1 line2"
    )


def test_invalid_module_name_rejected():
    hub = LogModule(sinks=[_Capture()])
    with pytest.raises(ValueError):
        hub.bind("bad name")
    with pytest.raises(ValueError):
        hub.bind("send\nError bridgeadapter://x: injected")


def test_invalid_level_rejected():
    hub = LogModule(sinks=[_Capture()])
    with pytest.raises(ValueError):
        hub.emit("trace", "send", "nope")


# ── hub + docking points ───────────────────────────────────────────────


def test_bound_module_logger_emits_record_with_fields():
    cap = _Capture()
    hub = LogModule(sinks=[cap])
    log = hub.bind("send")
    log.error("failed, wrapper timeout", target="imsg~x", attempt=2)
    assert len(cap.records) == 1
    rec = cap.records[0]
    assert rec.module == "send"
    assert rec.level == "error"
    assert rec.message == "failed, wrapper timeout"
    assert rec.fields == {"target": "imsg~x", "attempt": 2}
    assert rec.ts.endswith("Z")


def test_level_methods_map_to_levels():
    cap = _Capture()
    log = LogModule(sinks=[cap]).bind("unified")
    log.debug("d")
    log.info("i")
    log.warn("w")
    log.error("e")
    assert [r.level for r in cap.records] == ["debug", "info", "warn", "error"]


def test_warning_alias_is_warn():
    cap = _Capture()
    log = LogModule(sinks=[cap]).bind("send")
    log.warning("careful")
    assert cap.records[0].level == "warn"


def test_hub_level_threshold_filters():
    cap = _Capture()
    hub = LogModule(sinks=[cap], min_level="warn")
    hub.bind("send").info("hidden")
    hub.bind("send").warn("shown")
    assert [r.message for r in cap.records] == ["shown"]


def test_add_and_remove_sink_is_live():
    a, b = _Capture(), _Capture()
    hub = LogModule(sinks=[a])
    log = hub.bind("buffer")
    log.info("one")
    hub.add_sink(b)
    log.info("two")
    hub.remove_sink(a)
    log.info("three")
    assert [r.message for r in a.records] == ["one", "two"]
    assert [r.message for r in b.records] == ["two", "three"]


def test_sink_exception_is_swallowed_and_other_sinks_still_get_record():
    class _Broken:
        def emit(self, record):
            raise RuntimeError("disk full")

    cap = _Capture()
    hub = LogModule(sinks=[_Broken(), cap])
    hub.bind("send").error("still delivered")
    assert [r.message for r in cap.records] == ["still delivered"]


def test_hub_state_survives_sink_mutation_snapshot():
    class _Mutating:
        def __init__(self, hub):
            self.hub = hub
            self.calls = 0

        def emit(self, record):
            self.calls += 1
            if self.calls == 1:
                self.hub.remove_sink(self)

    hub = LogModule(sinks=[])
    sink = _Mutating(hub)
    hub.add_sink(sink)
    hub.bind("send").info("x")
    assert sink.calls == 1


# ── sinks ──────────────────────────────────────────────────────────────


def test_file_sink_writes_label_line_with_timestamp(tmp_path):
    path = tmp_path / "adapter.log"
    sink = FileSink(path, min_level="info")
    hub = LogModule(sinks=[sink])
    log = hub.bind("send")
    log.debug("hidden at info threshold")
    log.error("failed, wrapper timeout")
    lines = path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert lines[0].endswith("Error bridgeadapter://send: failed, wrapper timeout")
    assert lines[0].split(" ", 1)[0].endswith("Z")


def test_file_sink_appends(tmp_path):
    path = tmp_path / "adapter.log"
    hub = LogModule(sinks=[FileSink(path)])
    log = hub.bind("poll")
    log.info("first")
    log.info("second")
    assert len(path.read_text(encoding="utf-8").splitlines()) == 2


def test_journal_sink_writes_jsonl_records(tmp_path):
    path = tmp_path / "adapter.log.jsonl"
    hub = LogModule(sinks=[JournalSink(path, min_level="warn")])
    log = hub.bind("send")
    log.info("ignored")
    log.error("failed, wrapper timeout", target="imsg~x", attempt=2)
    rows = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 1
    row = rows[0]
    assert row["level"] == "error"
    assert row["module"] == "send"
    assert row["target"] == "bridgeadapter://send"
    assert row["message"] == "failed, wrapper timeout"
    assert row["fields"] == {"target": "imsg~x", "attempt": 2}
    assert row["ts"].endswith("Z")


def test_journal_sink_appends_two_records(tmp_path):
    path = tmp_path / "adapter.log.jsonl"
    hub = LogModule(sinks=[JournalSink(path)])
    log = hub.bind("buffer")
    log.info("a")
    log.warn("b")
    rows = [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines()]
    assert [r["message"] for r in rows] == ["a", "b"]


def test_stdlib_sink_bridges_to_adapter_logger(caplog):
    sink = StdlibSink()
    hub = LogModule(sinks=[sink])
    with caplog.at_level(logging.INFO, logger="adapter"):
        hub.bind("send").error("failed, wrapper timeout", target="imsg~x")
    recs = [r for r in caplog.records if r.name == "adapter"]
    assert recs, "stdlib bridge did not reach the 'adapter' logger"
    assert recs[-1].levelno == logging.ERROR
    assert "Error bridgeadapter://send: failed, wrapper timeout" in recs[-1].getMessage()
    assert getattr(recs[-1], "bridge_target", None) == "bridgeadapter://send"
    assert getattr(recs[-1], "bridge_module", None) == "send"


def test_default_hub_get_logger_binds_module(caplog):
    log = get_logger("send")
    assert log.module == "send"
    with caplog.at_level(logging.INFO, logger="adapter"):
        log.warn("default hub check")
    assert any("Warn bridgeadapter://send: default hub check" in r.getMessage() for r in caplog.records)


def test_concurrent_emits_do_not_lose_records(tmp_path):
    path = tmp_path / "adapter.log"
    hub = LogModule(sinks=[FileSink(path)])
    log = hub.bind("send")

    def worker(i):
        for j in range(25):
            log.info(f"w{i}-{j}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(path.read_text(encoding="utf-8").splitlines()) == 100
