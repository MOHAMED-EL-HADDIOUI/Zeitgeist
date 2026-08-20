"""Reliability: config-driven retry/timeout, checkpoint corruption recovery."""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace

import pytest
import requests
from conftest import FakeResponse, FakeSession

from zeitgeist.checkpoint import CheckpointStore, GdeltCheckpoint
from zeitgeist.config import HttpSettings
from zeitgeist.http import (
    RetryPolicy,
    TransientHTTPError,
    _is_transient,
    fetch_bytes,
)


def _settings(**http_overrides):
    return SimpleNamespace(
        http=HttpSettings(**{"timeout": 0.01, "retries": 3, "backoff_min": 0.0, "backoff_max": 0.0, "jitter": False, **http_overrides})
    )


def test_timeout_is_classified_transient():
    assert _is_transient(requests.exceptions.Timeout("slow"))
    assert _is_transient(requests.exceptions.ConnectTimeout("ct"))


def test_timeout_is_retried(tmp_path):
    session = FakeSession({})  # no routes -> we'll raise a Timeout for the url
    url = "http://x/timeout"

    class TimeoutSession(FakeSession):
        def get(self, u, timeout=None, **kw):
            self.calls.append((u, timeout))
            raise requests.exceptions.Timeout("timed out")

    s = TimeoutSession({})
    with pytest.raises(requests.exceptions.Timeout):
        fetch_bytes(s, url, settings=_settings(retries=3))
    # tenacity stop_after_attempt(3) => 3 total attempts (initial + 2 retries)
    assert len(s.calls) == 3


def test_non_transient_still_raises_without_retry():
    s = FakeSession({"http://x/missing": FakeResponse(status_code=404, url="http://x/missing")})
    with pytest.raises(requests.HTTPError):
        fetch_bytes(s, "http://x/missing", settings=_settings())
    assert len(s.calls) == 1


def test_transient_error_still_raised_after_retries_exhausted():
    s = FakeSession({"http://x/500": FakeResponse(status_code=500, url="http://x/500")})
    with pytest.raises(TransientHTTPError):
        fetch_bytes(s, "http://x/500", settings=_settings(retries=2))
    assert len(s.calls) == 2  # stop_after_attempt(2) => 2 total attempts


def test_retry_policy_from_settings():
    s = SimpleNamespace(http=HttpSettings(retries=7, timeout=9.5))
    p = RetryPolicy.from_settings(s)
    assert p.retries == 7
    assert p.timeout == 9.5


def test_retry_policy_defaults_when_no_http():
    p = RetryPolicy.from_settings(SimpleNamespace())
    assert p.retries == 4
    assert p.timeout == 30.0


# --- checkpoint corruption recovery ---


def test_corrupt_checkpoint_recovers_from_backup(tmp_path):
    store = CheckpointStore(tmp_path)
    gdelt = GdeltCheckpoint(store)
    gdelt.set_last_batch(datetime(2026, 8, 18, 0, 0))
    gdelt.set_last_batch(datetime(2026, 8, 18, 0, 15))  # .bak now holds 00:00

    # corrupt the canonical file
    (tmp_path / "gdelt.json").write_text("{ not valid json", encoding="utf-8")

    # recovery restores the prior good state (00:00) and re-ingest catches up
    recovered = GdeltCheckpoint(store)
    assert recovered.last_batch() == datetime(2026, 8, 18, 0, 0)
    # canonical file was restored to a valid json atomically
    assert (tmp_path / "gdelt.json").exists()


def test_corrupt_checkpoint_without_backup_resets(tmp_path):
    (tmp_path / "gdelt.json").write_text("{ not valid json", encoding="utf-8")
    store = CheckpointStore(tmp_path)
    assert GdeltCheckpoint(store).last_batch() is None


def test_invalid_batch_timestamp_treated_as_absent(tmp_path):
    store = CheckpointStore(tmp_path)
    store.save("gdelt", {"last_batch": "not-a-timestamp"})
    assert GdeltCheckpoint(store).last_batch() is None


def test_gdelt_checkpoint_typeless_value_is_none(tmp_path):
    store = CheckpointStore(tmp_path)
    store.save("gdelt", {"last_batch": 12345})
    assert GdeltCheckpoint(store).last_batch() is None
