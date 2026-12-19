"""Database reads and writes for ingestion. No decisions are made here; see pipeline.py."""

from __future__ import annotations

import hashlib
import logging
import socket
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from trendpipe.etl.adjust import ActionRow, Factor
from trendpipe.etl.dq import SERIES_CHECKS, Issue
from trendpipe.etl.normalize import Action

log = logging.getLogger(__name__)


def _none(v: object) -> object:
    """Python scalar for COPY/params: NaN and NA become NULL, numpy becomes python."""
    if v is None or v is pd.NA:
        return None
    if isinstance(v, np.generic):
        v = v.item()
    if isinstance(v, float) and np.isnan(v):
        return None
    return v


# ---------------------------------------------------------------- locking and runs

def lock_key(name: str) -> int:
    return int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big", signed=True)


def try_lock(conn: psycopg.Connection, name: str) -> bool:
    """Session-level advisory lock: released automatically if the process dies."""
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (lock_key(name),)).fetchone()
    return bool(row and row[0])


def unlock(conn: psycopg.Connection, name: str) -> None:
    """Best effort. Runs in `finally`, so it must not hide the error that got us here;
    the lock is released when the session ends anyway."""
    try:
        conn.execute("SELECT pg_advisory_unlock(%s)", (lock_key(name),))
    except psycopg.Error as exc:
        log.warning("could not release advisory lock", extra={"lock": name, "error": str(exc)})


def fail_orphaned_runs(conn: psycopg.Connection, job: str) -> int:
    """Only call while holding the job's lock: then no live process owns a 'running' row."""
    cur = conn.execute(
        "UPDATE ingestion_run SET status = 'failed', finished_at = now(), "
        "error = 'orphaned: the process running it stopped before finishing' "
        "WHERE job = %s AND status = 'running'",
        (job,),
    )
    return cur.rowcount


def start_run(
    conn: psycopg.Connection, *, job: str, source: str, mode: str, requested_start: date | None,
    requested_end: date | None, symbols_requested: int, code_version: str, config_hash: str, params: dict,
) -> int:
    row = conn.execute(
        "INSERT INTO ingestion_run (job, source, mode, requested_start, requested_end, symbols_requested, "
        "code_version, config_hash, host, params) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
        "RETURNING ingestion_run_id",
        (job, source, mode, requested_start, requested_end, symbols_requested, code_version, config_hash,
         socket.gethostname(), Jsonb(params)),
    ).fetchone()
    assert row is not None
    return int(row[0])


def finish_run(conn: psycopg.Connection, run_id: int, status: str, error: str | None = None) -> None:
    conn.execute(
        "UPDATE ingestion_run SET status = %s, finished_at = now(), error = %s WHERE ingestion_run_id = %s",
        (status, error, run_id),
    )


def add_run_counts(conn: psycopg.Connection, run_id: int, *, fetched: int = 0, inserted: int = 0,
                   unchanged: int = 0, quarantined: int = 0, failed_symbols: int = 0) -> None:
    conn.execute(
        "UPDATE ingestion_run SET rows_fetched = rows_fetched + %s, rows_inserted = rows_inserted + %s, "
        "rows_unchanged = rows_unchanged + %s, rows_quarantined = rows_quarantined + %s, "
        "symbols_failed = symbols_failed + %s WHERE ingestion_run_id = %s",
        (fetched, inserted, unchanged, quarantined, failed_symbols, run_id),
    )


def record_item(conn: psycopg.Connection, run_id: int, instrument_id: int, *, status: str,
                fetch_start: date | None = None, fetch_end: date | None = None, attempts: int = 0,
                fetched: int = 0, inserted: int = 0, quarantined: int = 0, error: str | None = None) -> None:
    conn.execute(
        "INSERT INTO ingestion_run_item (ingestion_run_id, instrument_id, status, fetch_start, fetch_end, "
        "attempts, rows_fetched, rows_inserted, rows_quarantined, error) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (run_id, instrument_id, status, fetch_start, fetch_end, attempts, fetched, inserted, quarantined, error),
    )


def add_check_counts(conn: psycopg.Connection, run_id: int, checked: dict[str, int], failed: Counter) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO dq_check_run (ingestion_run_id, check_name, rows_checked, rows_failed) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (ingestion_run_id, check_name) DO UPDATE SET "
            "rows_checked = dq_check_run.rows_checked + EXCLUDED.rows_checked, "
            "rows_failed = dq_check_run.rows_failed + EXCLUDED.rows_failed",
            [(run_id, c, n, min(failed.get(c, 0), n)) for c, n in checked.items()],
        )


# ---------------------------------------------------------------- instruments

@dataclass(frozen=True)
class InstrumentRef:
    instrument_id: int
    symbol: str
    vendor_symbol: str


def universe_instruments(conn: psycopg.Connection, index_code: str, vendor: str,
                         symbols: Sequence[str] | None = None) -> list[InstrumentRef]:
    """Members of the latest snapshot of `index_code`, plus every benchmark."""
    rows = conn.execute(
        """
        SELECT i.instrument_id, i.symbol, v.vendor_symbol
        FROM instrument i
        JOIN vendor_symbol v ON v.instrument_id = i.instrument_id AND v.vendor = %(vendor)s
        WHERE i.asset_class <> 'equity'
           OR i.instrument_id IN (
                SELECT m.instrument_id FROM universe_snapshot_member m
                JOIN universe_snapshot s USING (universe_snapshot_id)
                WHERE s.index_code = %(index)s
                  AND s.as_of_date = (SELECT max(as_of_date) FROM universe_snapshot WHERE index_code = %(index)s))
        ORDER BY i.symbol
        """,
        {"vendor": vendor, "index": index_code},
    ).fetchall()
    refs = [InstrumentRef(*r) for r in rows]
    if symbols:
        wanted = {s.upper() for s in symbols}
        refs = [r for r in refs if r.symbol.upper() in wanted]
        unknown = wanted - {r.symbol.upper() for r in refs}
        if unknown:
            raise LookupError(f"not in the universe or benchmarks: {', '.join(sorted(unknown))}")
    return refs


def last_raw_dates(conn: psycopg.Connection, source: str, instrument_ids: Sequence[int]) -> dict[int, date]:
    rows = conn.execute(
        "SELECT instrument_id, max(trade_date) FROM bar_daily_raw "
        "WHERE source = %s AND instrument_id = ANY(%s) GROUP BY instrument_id",
        (source, list(instrument_ids)),
    ).fetchall()
    return {iid: d for iid, d in rows}


# ---------------------------------------------------------------- raw layer

_RAW_COLUMNS = ("trade_date", "open", "high", "low", "close", "volume",
                "vendor_close", "vendor_adj_close", "split_multiplier")


def insert_raw(conn: psycopg.Connection, instrument_id: int, source: str, run_id: int,
               bars: pd.DataFrame) -> set[date]:
    """Insert bars that are not stored yet. Returns the dates actually inserted.

    COPY into a session-local staging table, then one INSERT ... ON CONFLICT DO NOTHING:
    fast, and a re-run inserts zero rows.
    """
    if bars.empty:
        return set()
    with conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE IF NOT EXISTS stage_raw ("
            "trade_date DATE, open FLOAT8, high FLOAT8, low FLOAT8, close FLOAT8, volume BIGINT, "
            "vendor_close FLOAT8, vendor_adj_close FLOAT8, split_multiplier FLOAT8) ON COMMIT DELETE ROWS"
        )
        cur.execute("TRUNCATE stage_raw")
        with cur.copy(f"COPY stage_raw ({', '.join(_RAW_COLUMNS)}) FROM STDIN") as cp:
            for rec in bars[list(_RAW_COLUMNS)].itertuples(index=False):
                cp.write_row([_none(v) for v in rec])
        cur.execute(
            f"""
            INSERT INTO bar_daily_raw (instrument_id, source, ingestion_run_id, {', '.join(_RAW_COLUMNS)})
            SELECT %s, %s, %s, {', '.join(_RAW_COLUMNS)} FROM stage_raw
            ON CONFLICT (instrument_id, source, trade_date) DO NOTHING
            RETURNING trade_date
            """,
            (instrument_id, source, run_id),
        )
        return {r[0] for r in cur.fetchall()}


def read_raw(conn: psycopg.Connection, instrument_id: int, source: str,
             dates: Iterable[date] | None = None) -> pd.DataFrame:
    sql = ("SELECT trade_date, open, high, low, close, volume, vendor_adj_close, ingestion_run_id "
           "FROM bar_daily_raw WHERE instrument_id = %s AND source = %s")
    params: list = [instrument_id, source]
    if dates is not None:
        sql += " AND trade_date = ANY(%s)"
        params.append(list(dates))
    rows = conn.execute(sql + " ORDER BY trade_date", params).fetchall()
    df = pd.DataFrame(rows, columns=["trade_date", "open", "high", "low", "close", "volume",
                                     "vendor_adj_close", "ingestion_run_id"])
    for c in ("open", "high", "low", "close", "vendor_adj_close"):
        df[c] = df[c].astype("float64")
    df["volume"] = df["volume"].astype("Int64")
    return df


# ---------------------------------------------------------------- corporate actions

def insert_actions(conn: psycopg.Connection, instrument_id: int, source: str, run_id: int,
                   actions: Sequence[Action]) -> int:
    inserted = 0
    for a in actions:
        cur = conn.execute(
            "INSERT INTO corporate_action (instrument_id, ex_date, action_type, split_ratio, cash_amount, "
            "vendor_amount, source, ingestion_run_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (instrument_id, ex_date, action_type, source) DO NOTHING",
            (instrument_id, a.ex_date, a.action_type, a.split_ratio, a.cash_amount, a.vendor_amount, source, run_id),
        )
        inserted += cur.rowcount
    return inserted


def read_actions(conn: psycopg.Connection, instrument_id: int, source: str) -> list[ActionRow]:
    rows = conn.execute(
        "SELECT corporate_action_id, ex_date, action_type, split_ratio, cash_amount FROM corporate_action "
        "WHERE instrument_id = %s AND source = %s ORDER BY ex_date, corporate_action_id",
        (instrument_id, source),
    ).fetchall()
    return [ActionRow(*r) for r in rows]


def replace_factors(conn: psycopg.Connection, instrument_id: int, factors: Sequence[Factor]) -> None:
    conn.execute("DELETE FROM adjustment_factor WHERE instrument_id = %s", (instrument_id,))
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO adjustment_factor (instrument_id, ex_date, split_factor, dividend_factor, "
            "corporate_action_ids) VALUES (%s, %s, %s, %s, %s)",
            [(instrument_id, f.ex_date, f.split_factor, f.dividend_factor, list(f.corporate_action_ids))
             for f in factors],
        )


# ---------------------------------------------------------------- data quality

def upsert_issues(conn: psycopg.Connection, instrument_id: int, source: str, run_id: int,
                  issues: Sequence[Issue]) -> None:
    """Insert new issues; refresh open ones; reopen resolved ones that came back.
    A human 'accepted' decision is never overwritten."""
    if not issues:
        return
    # One row per key: a batch may raise the same check twice for a date; keep the most severe.
    by_key: dict[tuple[str, date], Issue] = {}
    for i in issues:
        k = (i.check, i.trade_date)
        if k not in by_key or (i.severity == "error" and by_key[k].severity == "warn"):
            by_key[k] = i
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO dq_issue (check_name, severity, instrument_id, trade_date, source, quarantined,
                                  message, observed, first_seen_run_id, last_seen_run_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (check_name, instrument_id, trade_date, source) DO UPDATE SET
                severity = EXCLUDED.severity,
                quarantined = EXCLUDED.quarantined,
                message = EXCLUDED.message,
                observed = EXCLUDED.observed,
                last_seen_run_id = EXCLUDED.last_seen_run_id,
                last_seen_at = now(),
                occurrences = dq_issue.occurrences + 1,
                status = 'open',
                resolved_at = NULL,
                resolution_note = NULL
            WHERE dq_issue.status <> 'accepted'
            """,
            [(i.check, i.severity, instrument_id, i.trade_date, source, i.quarantined, i.message,
              Jsonb(i.observed), run_id, run_id) for i in by_key.values()],
        )


def resolve_cleared(conn: psycopg.Connection, instrument_id: int, source: str, run_id: int,
                    start: date, end: date, still_present: Sequence[Issue]) -> int:
    """Close open series issues in [start, end] that this evaluation no longer finds,
    for example a gap the vendor has since filled."""
    cur = conn.execute(
        """
        UPDATE dq_issue SET status = 'resolved', resolved_at = now(),
               resolution_note = 'no longer found by run ' || %(run)s::text
        WHERE instrument_id = %(iid)s AND source = %(source)s AND status = 'open'
          AND check_name = ANY(%(checks)s) AND trade_date BETWEEN %(start)s AND %(end)s
          AND (check_name, trade_date) NOT IN (
                SELECT * FROM unnest(%(c)s::text[], %(d)s::date[]))
        """,
        {"run": run_id, "iid": instrument_id, "source": source, "checks": list(SERIES_CHECKS),
         "start": start, "end": end,
         "c": [i.check for i in still_present], "d": [i.trade_date for i in still_present]},
    )
    return cur.rowcount


def resolve_batch_issues(conn: psycopg.Connection, instrument_id: int, source: str, run_id: int,
                         check: str, filled: Iterable[date]) -> int:
    """Close batch issues whose date now has a stored bar, e.g. an empty row later filled."""
    filled = list(filled)
    if not filled:
        return 0
    cur = conn.execute(
        "UPDATE dq_issue SET status = 'resolved', resolved_at = now(), "
        "resolution_note = 'bar stored by run ' || %s::text "
        "WHERE instrument_id = %s AND source = %s AND check_name = %s AND status = 'open' "
        "AND trade_date = ANY(%s)",
        (run_id, instrument_id, source, check, filled),
    )
    return cur.rowcount


def quarantined_dates(conn: psycopg.Connection, instrument_id: int, source: str) -> set[date]:
    rows = conn.execute(
        "SELECT DISTINCT trade_date FROM dq_issue WHERE instrument_id = %s AND source = %s "
        "AND status = 'open' AND quarantined",
        (instrument_id, source),
    ).fetchall()
    return {r[0] for r in rows}


# ---------------------------------------------------------------- clean layer

_CLEAN_COLUMNS = ("instrument_id", "trade_date", "open", "high", "low", "close", "volume", "adj_factor",
                  "source", "raw_ingestion_run_id", "built_by_run_id")


def rebuild_clean(conn: psycopg.Connection, instrument_id: int, source: str, run_id: int,
                  raw: pd.DataFrame, adj_factor: np.ndarray, quarantined: set[date]) -> int:
    """Replace the instrument's clean bars: raw minus quarantined rows, with factors.

    A full rebuild per instrument is deliberate: a new dividend changes the factor of every
    earlier bar anyway, and 3k rows per instrument cost a few milliseconds. Readers see the
    old or the new set, never a mix (MVCC). A row that breaks a price invariant without an
    open quarantine makes the CHECK constraints fail the transaction loudly.
    """
    keep = ~raw["trade_date"].isin(quarantined).to_numpy()
    conn.execute("DELETE FROM bar_daily WHERE instrument_id = %s", (instrument_id,))
    rows = raw.loc[keep]
    factors = adj_factor[keep]
    with conn.cursor() as cur, cur.copy(f"COPY bar_daily ({', '.join(_CLEAN_COLUMNS)}) FROM STDIN") as cp:
        for rec, f in zip(rows.itertuples(index=False), factors):
            cp.write_row([instrument_id, rec.trade_date, _none(rec.open), _none(rec.high), _none(rec.low),
                          _none(rec.close), _none(rec.volume), float(f), source, int(rec.ingestion_run_id), run_id])
    return int(keep.sum())
