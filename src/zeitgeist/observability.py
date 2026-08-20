"""Observability: run identity + a structured metrics abstraction that is cloud-ready.

Everything here runs with zero external services: a run gets a UUID, ingesters
record typed metrics (counters / gauges / timings), and the metrics object emits
one JSON line per value at the end of the run. That line is the seam for a later
CloudWatch-embedded-metrics sink - nothing about the call sites changes when a
real sink is wired in. Locally, metrics are lossless (an in-memory accumulator +
optional INFO log); there is *no* implied AWS connectivity.

Run identity is stored in a contextvar so it flows into logs and metrics without
threading a `run_id` argument through every function signature (Lambda handlers
import the same package).
"""

from __future__ import annotations

import contextvars
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

log = logging.getLogger(__name__)

# --- run identity ---------------------------------------------------------------

_run_id: contextvars.ContextVar[str] = contextvars.ContextVar("run_id", default="")
_run_environment: contextvars.ContextVar[str] = contextvars.ContextVar(
    "run_environment", default="local"
)


def start_run(environment: str = "local") -> str:
    """Begin a pipeline run: generate a fresh UUID and bind it to this context.

    Returns the run id; it is also retrievable (in downstream calls) via
    `current_run_id()` without passing it around explicitly.
    """
    run_id = uuid.uuid4().hex
    _run_id.set(run_id)
    _run_environment.set(environment)
    log.info("run started (run_id=%s environment=%s)", run_id, environment)
    return run_id


def current_run_id() -> str:
    """The active run id, or '' when no run has been started (e.g. ad-hoc calls)."""
    return _run_id.get()


# --- metrics --------------------------------------------------------------------


@dataclass
class Metrics:
    """A small typed-metrics accumulator. Counters increment, gauges set a value,
    timings record durations. `as_dict()` flattens to a JSON-serialisable dump;
    `emit()` logs that dump as a single structured line.

    This is deliberately shell-thin: no namespaces, no external agent, no I/O on
    every call. A CloudWatch sink later becomes a `Metrics` subclass whose methods
    push to put_metric_data; the count/gauge/timing call sites stay identical.
    """

    namespace: str = "zeitgeist"
    run_id: str = ""
    _counters: dict[str, int] = field(default_factory=dict)
    _gauges: dict[str, float] = field(default_factory=dict)
    _timings: dict[str, list[float]] = field(default_factory=dict)

    # -- recording ---------------------------------------------------------------
    def increment(self, name: str, value: int = 1) -> None:
        self._counters[name] = self._counters.get(name, 0) + value

    def gauge(self, name: str, value: float) -> None:
        self._gauges[name] = value

    def timing(self, name: str, seconds: float) -> None:
        self._timings.setdefault(name, []).append(seconds)

    def timer(self, name: str):
        """Context manager: `with metrics.timer('gdelt.land_batch'): ...`."""
        return _Timer(self, name)

    # -- reporting ---------------------------------------------------------------
    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "namespace": self.namespace,
            "run_id": self.run_id,
            "counters": dict(self._counters),
            "gauges": dict(self._gauges),
            "timings": {
                name: {
                    "count": len(vals),
                    "sum_s": sum(vals),
                    "last_s": vals[-1] if vals else 0.0,
                }
                for name, vals in self._timings.items()
            },
        }
        return out

    def emit(self, logger: logging.Logger | None = None) -> None:
        """Write the accumulated metrics as one structured JSON line."""
        logger = logger or log
        logger.info("metrics %s", json.dumps(self.as_dict(), sort_keys=True))


class _Timer:
    def __init__(self, metrics: Metrics, name: str):
        self._metrics = metrics
        self._name = name
        self._start = 0.0

    def __enter__(self) -> _Timer:  # noqa: PYI034 - context manager returns self
        self._start = time.monotonic()
        return self

    def __exit__(self, *exc) -> None:
        self._metrics.timing(self._name, time.monotonic() - self._start)


def default_metrics(environment: str = "local") -> Metrics:
    """A metrics accumulator bound to the current run id (works with or without `start_run`)."""
    return Metrics(run_id=current_run_id() or "", namespace=f"zeitgeist.{environment}")
