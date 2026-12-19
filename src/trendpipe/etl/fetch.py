"""Calling a flaky vendor politely: rate limiting, retries with back-off, and
"empty when data was expected" treated as a failure, not as success.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from trendpipe.etl.sources import PermanentSourceError, RawResponse

log = logging.getLogger(__name__)


class RateLimiter:
    """Spaces calls at least 1/rate seconds apart, across all threads.

    Each caller reserves the next free slot under the lock and sleeps outside it, so
    one slow sleeper never blocks the others from reserving.
    """

    def __init__(
        self,
        rate_per_second: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._interval = 1.0 / rate_per_second
        self._clock = clock
        self._sleep = sleep
        self._next = float("-inf")
        self._lock = threading.Lock()

    def acquire(self) -> float:
        """Block until this caller may go. Returns the seconds waited."""
        with self._lock:
            now = self._clock()
            slot = max(now, self._next)
            self._next = slot + self._interval
        wait = slot - now
        if wait > 0:
            self._sleep(wait)
        return wait


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    base_seconds: float = 1.0
    cap_seconds: float = 30.0

    def delay(self, attempt: int, rng: random.Random) -> float:
        """Full-jitter exponential back-off: uniform(0, min(cap, base * 2^(attempt-1)))."""
        return rng.uniform(0.0, min(self.cap_seconds, self.base_seconds * 2 ** (attempt - 1)))


class NoDataError(Exception):
    """The vendor returned nothing for a window that contains completed sessions."""


class FetchFailed(Exception):
    def __init__(self, message: str, attempts: int) -> None:
        super().__init__(message)
        self.attempts = attempts


def fetch_with_retry(
    call: Callable[[], RawResponse],
    *,
    label: str,
    expect_data: bool,
    limiter: RateLimiter,
    policy: RetryPolicy,
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
) -> tuple[RawResponse, int]:
    """Run `call` with rate limiting and retries. Returns (response, attempts used).

    Every vendor error is retried except PermanentSourceError: vendor libraries raise a
    zoo of exception types for throttling and network trouble, so retrying all of them,
    a bounded number of times, is safer than guessing which are transient.
    """
    rng = rng or random.Random()
    last_error: Exception | None = None
    for attempt in range(1, policy.max_attempts + 1):
        limiter.acquire()
        try:
            response = call()
            if expect_data and response.empty:
                raise NoDataError("empty response for a window with completed sessions")
            return response, attempt
        except PermanentSourceError as exc:
            raise FetchFailed(f"{label}: {exc}", attempt) from exc
        except Exception as exc:  # noqa: BLE001 - see docstring
            last_error = exc
            if attempt == policy.max_attempts:
                break
            pause = policy.delay(attempt, rng)
            log.warning(
                "fetch failed, retrying",
                extra={"symbol": label, "attempt": attempt, "retry_in_s": round(pause, 2),
                       "error": f"{type(exc).__name__}: {exc}"},
            )
            sleep(pause)
    raise FetchFailed(
        f"{label}: gave up after {policy.max_attempts} attempts: {type(last_error).__name__}: {last_error}",
        policy.max_attempts,
    ) from last_error
