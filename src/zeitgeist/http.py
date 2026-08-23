"""Shared HTTP session: explicit timeout + config-driven retry on transient failures.

Retries 5xx/429/connection/timeout errors with exponential backoff + jitter.
404s are returned as-is so callers can decide (GDELT grid batches tolerate 404
at the edges). The retry policy is resolved per-call from `settings` (a
HttpSettings object) or, if omitted, from the module DEFAULT_RETRY constants -
so existing callers that pass only `session` keep working unchanged.

Callers are expected to pass `settings` (a Settings object) to make the policy
configurable; the fallback preserves the pre-existing hardcoded behavior.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

USER_AGENT = "zeitgeist/1.0 (+https://github.com/zeitgeist/zeitgeist)"  # no placeholder
DEFAULT_TIMEOUT = 30.0
DEFAULT_RETRIES = 4
DEFAULT_BACKOFF_MIN = 1.0
DEFAULT_BACKOFF_MAX = 20.0


class TransientHTTPError(requests.RequestException):
    """5xx / 429 response - worth retrying."""

    def __init__(self, status_code: int, url: str):
        super().__init__(f"HTTP {status_code} for {url}")
        self.status_code = status_code
        self.url = url


def _is_transient(exc: BaseException) -> bool:
    if isinstance(exc, TransientHTTPError):
        return True
    # ConnectionError covers DNS failure, TCP reset, etc. Timeout was previously
    # NOT retried despite being the classic transient failure - now it is.
    return isinstance(
        exc, (requests.exceptions.ConnectionError, requests.exceptions.Timeout)
    )


def make_session() -> requests.Session:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    adapter = HTTPAdapter(pool_maxsize=4)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


@dataclass(frozen=True)
class RetryPolicy:
    """Retry parameters pulled from HttpSettings (see config.py)."""

    timeout: float = DEFAULT_TIMEOUT
    retries: int = DEFAULT_RETRIES
    backoff_min: float = DEFAULT_BACKOFF_MIN
    backoff_max: float = DEFAULT_BACKOFF_MAX
    jitter: bool = True

    @classmethod
    def from_settings(cls, settings) -> RetryPolicy:
        http = getattr(settings, "http", None)
        if http is None:
            return cls()
        return cls(
            timeout=http.timeout,
            retries=http.retries,
            backoff_min=http.backoff_min,
            backoff_max=http.backoff_max,
            jitter=getattr(http, "jitter", True),
        )


def _wait_with_jitter(
    jitter: bool,
    multiplier: float = 1,
    backoff_min: float = 0,
    backoff_max: float = 20.0,
) -> Callable[..., float]:
    """tenacity wait strategy: exponential backoff + optional jitter.

    Jitter is uniform in [delay/2, delay]; with jitter=False the raw exponential
    backoff is returned. `backoff_max` caps the result in both modes.
    """
    base = wait_exponential(multiplier=multiplier, min=backoff_min, max=backoff_max)

    def _wait(retry_state: Any) -> float:
        delay = base(retry_state)
        if jitter:
            jittered = delay * (0.5 + random.random() * 0.5)
            return min(jittered, backoff_max)
        return delay

    return _wait


def fetch_bytes(session, url, *, timeout=None, settings=None) -> bytes:
    """GET url with configurable retry policy.

    `timeout` and `settings` are both optional: `timeout` wins for the per-request
    timeout, `settings` (a Settings object, or anything carrying `.http`) drives the
    retry count/backoff. Omitting both reproduces the historical hardcoded behavior.

    The retry decorator wraps the full fetch (status check + raise), so both
    network errors AND 5xx/429 responses are retried.
    """
    policy = RetryPolicy.from_settings(settings) if settings is not None else RetryPolicy()
    req_timeout = timeout if timeout is not None else policy.timeout

    @retry(
        retry=retry_if_exception(_is_transient),
        stop=stop_after_attempt(policy.retries),
        wait=_wait_with_jitter(
            jitter=policy.jitter,
            multiplier=1,
            backoff_min=policy.backoff_min,
            backoff_max=policy.backoff_max,
        ),
        reraise=True,
    )
    def _fetch(sess, u, t) -> bytes:
        resp = sess.get(u, timeout=t)
        if resp.status_code == 429 or resp.status_code >= 500:
            raise TransientHTTPError(resp.status_code, u)
        resp.raise_for_status()
        return resp.content

    return _fetch(session, url, req_timeout)
