import random
from datetime import date, datetime, time, timezone

import pandas as pd
import pytest

from trendpipe.etl.calendar import Calendar, build_calendar, last_complete_session
from trendpipe.etl.fetch import FetchFailed, RateLimiter, RetryPolicy, fetch_with_retry
from trendpipe.etl.sources import BAR_COLUMNS, PermanentSourceError, RawResponse

from pathlib import Path

SPECIALS = Path(__file__).resolve().parents[1] / "data" / "calendar" / "nse_special_sessions.csv"


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.sleeps.append(s)
        self.t += s


def test_rate_limiter_spaces_calls():
    clock = FakeClock()
    limiter = RateLimiter(2.0, clock=clock, sleep=clock.sleep)
    for _ in range(4):
        limiter.acquire()
    assert clock.sleeps == [0.5, 0.5, 0.5]


def test_backoff_is_bounded_by_the_cap():
    policy = RetryPolicy(max_attempts=10, base_seconds=1.0, cap_seconds=8.0)
    rng = random.Random(1)
    delays = [policy.delay(a, rng) for a in range(1, 10)]
    assert all(0 <= d <= min(8.0, 2 ** (a - 1)) for a, d in zip(range(1, 10), delays))


def _ok():
    return RawResponse(bars=pd.DataFrame([(date(2024, 1, 2), 1, 1, 1, 1, 1, 1)], columns=BAR_COLUMNS))


def _empty():
    return RawResponse(bars=pd.DataFrame(columns=BAR_COLUMNS))


def _run(call, expect_data=True, attempts=4):
    clock = FakeClock()
    return fetch_with_retry(call, label="X", expect_data=expect_data,
                            limiter=RateLimiter(1000, clock=clock, sleep=clock.sleep),
                            policy=RetryPolicy(attempts, 1.0, 4.0), sleep=clock.sleep, rng=random.Random(0))


def test_transient_errors_are_retried():
    outcomes = [ConnectionError("reset"), TimeoutError("slow"), _ok()]

    def call():
        o = outcomes.pop(0)
        if isinstance(o, Exception):
            raise o
        return o

    response, attempts = _run(call)
    assert attempts == 3 and not response.empty


def test_permanent_errors_are_not_retried():
    calls = []

    def call():
        calls.append(1)
        raise PermanentSourceError("no such ticker")

    with pytest.raises(FetchFailed, match="no such ticker"):
        _run(call)
    assert len(calls) == 1


def test_empty_response_is_a_failure_only_when_sessions_were_expected():
    assert _run(_empty, expect_data=False)[1] == 1
    with pytest.raises(FetchFailed, match="gave up after 4 attempts: NoDataError"):
        _run(_empty, expect_data=True)


def test_calendar_classification():
    days = {d.cal_date: d.session for d in build_calendar(date(2021, 2, 20), date(2025, 2, 3), SPECIALS)}
    assert days[date(2024, 1, 26)] == "holiday"     # Republic Day
    assert days[date(2024, 1, 27)] == "weekend"
    assert days[date(2024, 1, 29)] == "regular"
    assert days[date(2024, 11, 1)] == "special"     # Muhurat trading, one hour
    assert days[date(2021, 2, 24)] == "regular"     # extended session after an outage, still regular
    assert days[date(2025, 2, 1)] == "special"      # Saturday budget session, from the file


def test_last_complete_session_waits_for_the_ready_time():
    cal = Calendar(regular=frozenset({date(2026, 12, 14), date(2026, 12, 15)}),
                   trading=frozenset({date(2026, 12, 14), date(2026, 12, 15)}),
                   first=date(2026, 12, 14), last=date(2026, 12, 15))
    ready = time(20, 0)
    before = datetime(2026, 12, 15, 7, 30, tzinfo=timezone.utc)    # 13:00 IST, market open
    after = datetime(2026, 12, 15, 15, 0, tzinfo=timezone.utc)     # 20:30 IST
    assert last_complete_session(cal, before, "Asia/Kolkata", ready) == date(2026, 12, 14)
    assert last_complete_session(cal, after, "Asia/Kolkata", ready) == date(2026, 12, 15)
