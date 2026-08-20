"""Observability: run identity + metrics accumulator (local-only, no external services)."""

from __future__ import annotations

import json
import logging

from zeitgeist.observability import (
    current_run_id,
    default_metrics,
    start_run,
)


def test_start_run_binds_identity():
    run_id = start_run(environment="test")
    assert run_id
    assert len(run_id) == 32  # uuid4().hex
    assert current_run_id() == run_id


def test_current_run_id_is_a_string():
    # always a str; '' when no run has been started in this context
    assert isinstance(current_run_id(), str)


def test_metrics_records_counter_and_gauge():
    m = default_metrics("test")
    m.increment("events")
    m.increment("events", 4)
    m.gauge("rows_written", 2051)
    d = m.as_dict()
    assert d["counters"]["events"] == 5
    assert d["gauges"]["rows_written"] == 2051.0


def test_metrics_timing_summarises_multiple_samples():
    m = default_metrics("test")
    m.timing("batch", 1.0)
    m.timing("batch", 3.0)
    t = m.as_dict()["timings"]["batch"]
    assert t == {"count": 2, "sum_s": 4.0, "last_s": 3.0}


def test_metrics_timer_context_manager():
    m = default_metrics("test")
    with m.timer("block"):
        pass
    assert m.as_dict()["timings"]["block"]["count"] == 1


def test_metrics_emit_writes_one_json_line(caplog):
    m = default_metrics("test")
    m.increment("events", 2)
    with caplog.at_level(logging.INFO, logger="zeitgeist.observability"):
        m.emit()
    # the structured payload survives a json round-trip
    line = caplog.text
    assert "metrics " in line
    payload = json.loads(line.split("metrics ", 1)[1])
    assert payload["counters"]["events"] == 2
    assert payload["namespace"] == "zeitgeist.test"
