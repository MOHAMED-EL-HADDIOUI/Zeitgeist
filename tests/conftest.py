"""Shared test doubles for the HTTP layer (no network in unit tests)."""

from __future__ import annotations

import requests


class FakeResponse:
    """Minimal requests.Response double."""

    def __init__(self, content: bytes = b"", status_code: int = 200, url: str = ""):
        self.content = content
        self.status_code = status_code
        self.url = url

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)


class FakeSession:
    """requests.Session double: canned per-URL responses, or exceptions to raise."""

    def __init__(self, routes: dict):
        self.routes = routes
        self.calls: list[tuple[str, float | None]] = []

    def get(self, url, timeout=None, **kwargs):
        self.calls.append((url, timeout))
        if url not in self.routes:
            raise AssertionError(f"unexpected URL in test: {url}")
        value = self.routes[url]
        if isinstance(value, BaseException):
            raise value
        return value
