"""HTTP session hygiene: UA header, transient-error classification, 404 pass-through."""

from __future__ import annotations

import pytest
import requests
from conftest import FakeResponse, FakeSession

from zeitgeist.http import TransientHTTPError, _is_transient, fetch_bytes, make_session


def test_make_session_sets_user_agent():
    assert make_session().headers["User-Agent"].startswith("zeitgeist/")


def test_fetch_bytes_returns_content_on_200():
    session = FakeSession({"http://x/a": FakeResponse(b"hello")})
    assert fetch_bytes(session, "http://x/a") == b"hello"


def test_fetch_bytes_raises_on_404_without_retry():
    session = FakeSession(
        {"http://x/missing": FakeResponse(status_code=404, url="http://x/missing")}
    )
    with pytest.raises(requests.HTTPError):
        fetch_bytes(session, "http://x/missing")
    # 404 must not trigger the tenacity retry loop
    assert len(session.calls) == 1


def test_is_transient_classification():
    assert _is_transient(TransientHTTPError(503, "u"))
    assert _is_transient(TransientHTTPError(429, "u"))
    assert _is_transient(requests.exceptions.ConnectionError())
    assert not _is_transient(requests.HTTPError("404"))
    assert not _is_transient(ValueError("boom"))
