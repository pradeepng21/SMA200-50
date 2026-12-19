"""NSE trading calendar.

Source: pandas_market_calendars' NSE calendar, plus a small committed file of special
sessions the library is missing (weekend Muhurat sessions, the 2025 budget Saturday).

The library is a better source than Yahoo's index: Yahoo's ^NSEI is missing about nine
real sessions since 2015 that the constituents do have.

Sessions shorter than two hours (Muhurat trading) are 'special'. Gap checks don't
require a bar on them, but a bar on one is not off-calendar either.
"""

from __future__ import annotations

import csv
import logging
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg

log = logging.getLogger(__name__)

EXCHANGE = "NSE"
_SPECIAL_MAX_HOURS = 2.0


@dataclass(frozen=True)
class CalendarDay:
    cal_date: date
    session: str          # regular | special | holiday | weekend
    description: str | None
    source: str


def build_calendar(start: date, end: date, special_sessions_file: Path | None) -> list[CalendarDay]:
    """Every calendar day in [start, end], classified."""
    import pandas_market_calendars as mcal

    cal = mcal.get_calendar("NSE")
    source = f"pandas_market_calendars {mcal.__version__} NSE"
    # The library lists holidays year by year. A year with any holiday listed is covered.
    last_listed = max(cal.holidays().holidays).astype("datetime64[D]").item()
    known_until = date(last_listed.year, 12, 31)
    if end > known_until:
        log.warning(
            "calendar holidays are only known until %s; later holidays will look like sessions",
            known_until.isoformat(),
            extra={"known_until": known_until.isoformat(), "requested_end": end.isoformat()},
        )

    schedule = cal.schedule(start_date=start.isoformat(), end_date=end.isoformat())
    hours = (schedule["market_close"] - schedule["market_open"]).dt.total_seconds() / 3600
    sessions = {
        d.date(): ("special" if h < _SPECIAL_MAX_HOURS else "regular") for d, h in hours.items()
    }

    specials = _read_special_sessions(special_sessions_file)
    specials_source = f"file:{special_sessions_file.name}" if special_sessions_file else ""
    days: list[CalendarDay] = []
    for ts in pd.date_range(start, end, freq="D"):
        d = ts.date()
        if d in specials:
            days.append(CalendarDay(d, "special", specials[d], specials_source))
        elif d in sessions:
            kind = sessions[d]
            days.append(CalendarDay(d, kind, "short session (Muhurat)" if kind == "special" else None, source))
        else:
            days.append(CalendarDay(d, "weekend" if d.weekday() >= 5 else "holiday", None, source))
    return days


def _read_special_sessions(path: Path | None) -> dict[date, str]:
    if path is None:
        return {}
    with path.open(newline="", encoding="utf-8") as f:
        return {date.fromisoformat(r["cal_date"]): r["description"] for r in csv.DictReader(f)}


def load_calendar(conn: psycopg.Connection, days: list[CalendarDay]) -> int:
    """Upsert the days. Returns how many rows were inserted or changed."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE IF NOT EXISTS stage_calendar "
            "(cal_date DATE, session TEXT, description TEXT, source TEXT) ON COMMIT DELETE ROWS"
        )
        with cur.copy("COPY stage_calendar (cal_date, session, description, source) FROM STDIN") as cp:
            for d in days:
                cp.write_row((d.cal_date, d.session, d.description, d.source))
        cur.execute(
            """
            INSERT INTO trading_calendar (exchange, cal_date, session, description, source)
            SELECT %s, cal_date, session, description, source FROM stage_calendar
            ON CONFLICT (exchange, cal_date) DO UPDATE
                SET session = EXCLUDED.session, description = EXCLUDED.description, source = EXCLUDED.source
                WHERE (trading_calendar.session, trading_calendar.description, trading_calendar.source)
                      IS DISTINCT FROM (EXCLUDED.session, EXCLUDED.description, EXCLUDED.source)
            """,
            (EXCHANGE,),
        )
        return cur.rowcount


@dataclass(frozen=True)
class Calendar:
    """Read-only view of the stored calendar for a date range."""

    regular: frozenset[date]
    trading: frozenset[date]     # regular + special
    first: date
    last: date

    def regular_between(self, start: date, end: date) -> list[date]:
        return sorted(d for d in self.regular if start <= d <= end)


def read_calendar(conn: psycopg.Connection, start: date, end: date) -> Calendar:
    rows = conn.execute(
        "SELECT cal_date, session FROM trading_calendar WHERE exchange = %s AND cal_date BETWEEN %s AND %s",
        (EXCHANGE, start, end),
    ).fetchall()
    if not rows:
        raise LookupError(f"trading calendar is empty for {start}..{end}; run `trendpipe calendar load`")
    return Calendar(
        regular=frozenset(d for d, s in rows if s == "regular"),
        trading=frozenset(d for d, s in rows if s in ("regular", "special")),
        first=min(d for d, _ in rows),
        last=max(d for d, _ in rows),
    )


def last_complete_session(cal: Calendar, now: datetime, tz: str, ready: time) -> date:
    """The latest session whose bar is final at `now`.

    Today's session counts only after `ready` local time; before that the vendor is
    serving a live, still-changing bar.
    """
    local = now.astimezone(ZoneInfo(tz))
    today = local.date()
    candidates = [d for d in cal.trading if d < today or (d == today and local.time() >= ready)]
    if not candidates:
        raise LookupError(f"no completed session in the stored calendar before {today}")
    return max(candidates)


def ensure_calendar(conn: psycopg.Connection, start: date, through: date, special_sessions_file: Path | None) -> int:
    """Load the calendar from `start` to the end of `through`'s year, if anything changed."""
    end = date(through.year, 12, 31)
    days = build_calendar(start - timedelta(days=10), end, special_sessions_file)
    changed = load_calendar(conn, days)
    if changed:
        log.info("trading calendar updated", extra={"rows_changed": changed, "through": end.isoformat()})
    return changed
