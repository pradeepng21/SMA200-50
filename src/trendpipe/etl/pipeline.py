"""Ingestion orchestration: what to fetch, in which order, and what to do with it.

A run:
  1. takes the source's advisory lock (a second concurrent run is refused), and marks any
     'running' row left by a crashed process as failed
  2. refreshes the trading calendar and works out the last *final* session
  3. per instrument: fetch window = day after its last stored bar .. last final session.
     Already current means no request at all. This is what makes it incremental.
  4. fetches concurrently (thread pool, shared rate limiter, retries with back-off)
  5. per instrument, in one transaction: insert raw (ON CONFLICT DO NOTHING), insert
     corporate actions, recompute factors, run DQ, upsert issues, rebuild the clean layer,
     record the outcome. A crash loses at most the instrument in flight, and re-running
     picks up exactly where the last run stopped.
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg

from trendpipe.config import AppConfig
from trendpipe.etl import dq, store
from trendpipe.etl.calendar import Calendar, ensure_calendar, last_complete_session, read_calendar
from trendpipe.etl.fetch import FetchFailed, RateLimiter, RetryPolicy, fetch_with_retry
from trendpipe.etl.normalize import as_traded
from trendpipe.etl.sources import BarSource, RawResponse
from trendpipe.versioning import code_version

log = logging.getLogger(__name__)

JOB_BARS = "bars_daily"
JOB_RECHECK = "dq_recheck"


class IngestionLocked(RuntimeError):
    """Another ingestion for this source holds the lock."""


class IssueNotAcceptable(RuntimeError):
    """The issue doesn't exist, is not open, or is of a kind that cannot be accepted."""


@dataclass
class RunSummary:
    run_id: int
    job: str
    mode: str
    status: str
    eval_end: date | None
    requested: int = 0
    up_to_date: int = 0
    succeeded: int = 0
    failed: dict[str, str] = field(default_factory=dict)
    rows_fetched: int = 0
    rows_inserted: int = 0
    rows_quarantined: int = 0
    issues: Counter = field(default_factory=Counter)   # (check, severity) -> count in this run


@dataclass(frozen=True)
class _Plan:
    ref: store.InstrumentRef
    start: date
    previous_last: date | None


def ingest(
    conn: psycopg.Connection,
    config: AppConfig,
    source: BarSource,
    *,
    symbols: Sequence[str] | None = None,
    end: date | None = None,
    now: datetime | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> RunSummary:
    """Fetch whatever is missing, up to the last final session (or `end`), and load it."""
    lock_name = f"ingest:{source.name}"
    if not store.try_lock(conn, lock_name):
        raise IngestionLocked(f"another ingestion for {source.name} is running")
    try:
        return _ingest_locked(conn, config, source, symbols=symbols, end=end,
                              now=now or datetime.now(timezone.utc), sleep=sleep)
    finally:
        store.unlock(conn, lock_name)


def _ingest_locked(conn, config, source, *, symbols, end, now, sleep) -> RunSummary:
    ing = config.ingestion
    store.fail_orphaned_runs(conn, JOB_BARS)
    local_today = now.astimezone(ZoneInfo(ing.timezone)).date()
    ensure_calendar(conn, config.data.start_date, local_today, ing.special_sessions_file)
    cal = read_calendar(conn, config.data.start_date - timedelta(days=10), date(local_today.year, 12, 31))
    eval_end = end or last_complete_session(cal, now, ing.timezone, ing.data_ready_time)

    refs = store.universe_instruments(conn, config.universe.index_code, source.name, symbols)
    last = store.last_raw_dates(conn, source.name, [r.instrument_id for r in refs])
    plans = [_Plan(r, last[r.instrument_id] + timedelta(days=1) if r.instrument_id in last
                   else config.data.start_date, last.get(r.instrument_id)) for r in refs]
    due = [p for p in plans if p.start <= eval_end]
    mode = "backfill" if not last else "incremental"

    run_id = store.start_run(
        conn, job=JOB_BARS, source=source.name, mode=mode,
        # Nothing due means nothing requested: an empty window, not start > end.
        requested_start=min((p.start for p in due), default=None), requested_end=eval_end if due else None,
        symbols_requested=len(plans), code_version=code_version(), config_hash=config.ingestion_hash(),
        params={"symbols": list(symbols) if symbols else None, "eval_end": eval_end.isoformat(),
                "max_workers": ing.max_workers},
    )
    summary = RunSummary(run_id, JOB_BARS, mode, "running", eval_end, requested=len(plans))
    log.info("ingestion started", extra={"run_id": run_id, "mode": mode, "instruments": len(plans),
                                         "through": eval_end.isoformat()})
    try:
        for p in plans:
            if p.start > eval_end:
                store.record_item(conn, run_id, p.ref.instrument_id, status="up_to_date")
                summary.up_to_date += 1

        # Always request through local today: the vendor adjusts prices for every split up
        # to the moment of the request, and the response must list all of them to undo it.
        request_end = local_today + timedelta(days=1)
        limiter = RateLimiter(ing.requests_per_second)
        policy = RetryPolicy(ing.max_attempts, ing.backoff_base_seconds, ing.backoff_cap_seconds)

        def fetch(p: _Plan) -> tuple[RawResponse, int]:
            return fetch_with_retry(
                lambda: source.fetch_daily(p.ref.vendor_symbol, p.start, request_end),
                label=p.ref.symbol, expect_data=bool(cal.regular_between(p.start, eval_end)),
                limiter=limiter, policy=policy, sleep=sleep,
            )

        pool = ThreadPoolExecutor(max_workers=ing.max_workers, thread_name_prefix="fetch")
        try:
            futures: dict[Future, _Plan] = {pool.submit(fetch, p): p for p in due}
            for fut in as_completed(futures):
                _handle(conn, config, source.name, run_id, futures[fut], fut, cal, eval_end, summary)
        finally:
            pool.shutdown(wait=True, cancel_futures=True)

        attempted = summary.succeeded + len(summary.failed)
        summary.status = ("succeeded" if not summary.failed
                          else "failed" if attempted and not summary.succeeded else "partial")
        store.finish_run(conn, run_id, summary.status,
                         "; ".join(f"{s}: {e}" for s, e in sorted(summary.failed.items())) or None)
    except BaseException as exc:
        summary.status = "failed"
        store.finish_run(conn, run_id, "failed", f"{type(exc).__name__}: {exc}")
        raise
    log.info("ingestion finished", extra={
        "run_id": run_id, "status": summary.status, "up_to_date": summary.up_to_date,
        "succeeded": summary.succeeded, "failed": len(summary.failed),
        "rows_inserted": summary.rows_inserted, "rows_quarantined": summary.rows_quarantined})
    return summary


def _handle(conn, config, source_name, run_id, plan: _Plan, fut: Future, cal: Calendar,
            eval_end: date, summary: RunSummary) -> None:
    ref = plan.ref
    try:
        response, attempts = fut.result()
    except FetchFailed as exc:
        _record_failure(conn, run_id, plan, eval_end, str(exc), exc.attempts, summary)
        return
    try:
        with conn.transaction():
            fetched, inserted, quarantined, counts = _load_instrument(
                conn, config, source_name, run_id, plan, response, attempts, cal, eval_end)
    except Exception as exc:  # one bad instrument must not sink the run
        log.exception("loading failed", extra={"symbol": ref.symbol})
        _record_failure(conn, run_id, plan, eval_end, f"load error: {type(exc).__name__}: {exc}", attempts, summary)
        return
    summary.succeeded += 1
    summary.rows_fetched += fetched
    summary.rows_inserted += inserted
    summary.rows_quarantined += quarantined
    summary.issues.update(counts)


def _record_failure(conn, run_id, plan: _Plan, eval_end, error: str, attempts: int, summary: RunSummary) -> None:
    log.error("instrument failed", extra={"symbol": plan.ref.symbol, "error": error})
    with conn.transaction():
        store.record_item(conn, run_id, plan.ref.instrument_id, status="failed", fetch_start=plan.start,
                          fetch_end=eval_end, attempts=attempts, error=error[:2000])
        store.add_run_counts(conn, run_id, failed_symbols=1)
    summary.failed[plan.ref.symbol] = error


def _load_instrument(conn, config, source_name, run_id, plan: _Plan, response: RawResponse, attempts: int,
                     cal: Calendar, eval_end: date) -> tuple[int, int, int, Counter]:
    iid = plan.ref.instrument_id
    bars, actions = as_traded(response, plan.start, eval_end)
    offered = len(bars)
    bars, batch_issues = dq.split_empty(bars)
    bars, dup_issues = dq.dedupe(bars)
    batch_issues += dup_issues

    inserted = store.insert_raw(conn, iid, source_name, run_id, bars)
    store.resolve_batch_issues(conn, iid, source_name, run_id, "empty_bar", inserted)
    offered_again = bars[~bars["trade_date"].isin(inserted)]
    if not offered_again.empty:
        stored = store.read_raw(conn, iid, source_name, offered_again["trade_date"].tolist())
        batch_issues += dq.restatements(offered_again, stored)
    store.insert_actions(conn, iid, source_name, run_id, actions)

    raw = store.read_raw(conn, iid, source_name)
    evaluate_from = plan.previous_last or (raw["trade_date"].iat[0] if not raw.empty else plan.start)
    issues, checked = assess_and_rebuild(conn, config, source_name, run_id, iid, raw, cal,
                                         evaluate_from, eval_end, batch_issues)
    checked["empty_bar"] = offered
    checked["duplicate"] = len(bars)
    checked["vendor_restatement"] = len(offered_again)

    failed = Counter(i.check for i in issues)
    store.add_check_counts(conn, run_id, checked, failed)
    quarantined = len({i.trade_date for i in issues if i.quarantined})
    store.record_item(conn, run_id, iid, status="succeeded", fetch_start=plan.start, fetch_end=eval_end,
                      attempts=attempts, fetched=len(response.bars), inserted=len(inserted),
                      quarantined=quarantined)
    store.add_run_counts(conn, run_id, fetched=len(response.bars), inserted=len(inserted),
                         unchanged=len(offered_again), quarantined=quarantined)
    log.info("instrument loaded", extra={
        "symbol": plan.ref.symbol, "window": f"{plan.start}..{eval_end}", "attempts": attempts,
        "fetched": len(response.bars), "inserted": len(inserted), "quarantined": quarantined,
        "issues": dict(failed)})
    return len(response.bars), len(inserted), quarantined, Counter((i.check, i.severity) for i in issues)


def assess_and_rebuild(conn, config: AppConfig, source_name: str, run_id: int, instrument_id: int, raw,
                       cal: Calendar, evaluate_from: date, eval_end: date,
                       extra_issues: Sequence[dq.Issue] = ()) -> tuple[list[dq.Issue], dict[str, int]]:
    """Run the series checks, store factors and issues, and rebuild the clean layer."""
    if raw.empty:
        return list(extra_issues), {}
    actions = store.read_actions(conn, instrument_id, source_name)
    ev = dq.evaluate(raw, actions, cal, evaluate_from=evaluate_from, eval_end=eval_end, cfg=config.dq)
    store.replace_factors(conn, instrument_id, ev.factors)
    issues = list(extra_issues) + ev.issues
    store.upsert_issues(conn, instrument_id, source_name, run_id, issues)
    store.resolve_cleared(conn, instrument_id, source_name, run_id, evaluate_from, eval_end, ev.issues)
    quarantined = store.quarantined_dates(conn, instrument_id, source_name)
    store.rebuild_clean(conn, instrument_id, source_name, run_id, raw, ev.adj_factor, quarantined)
    return issues, dict(ev.checked)


def recheck(conn: psycopg.Connection, config: AppConfig, source_name: str, *,
            symbols: Sequence[str] | None = None, now: datetime | None = None) -> RunSummary:
    """Re-run every series check over the full stored history, without fetching anything.

    Use it after changing DQ thresholds or accepting an issue. It shares the ingestion
    lock, so it never runs alongside a load.
    """
    lock_name = f"ingest:{source_name}"
    if not store.try_lock(conn, lock_name):
        raise IngestionLocked(f"an ingestion for {source_name} is running")
    try:
        store.fail_orphaned_runs(conn, JOB_RECHECK)
        now = now or datetime.now(timezone.utc)
        local_today = now.astimezone(ZoneInfo(config.ingestion.timezone)).date()
        cal = read_calendar(conn, config.data.start_date - timedelta(days=10), date(local_today.year, 12, 31))
        refs = store.universe_instruments(conn, config.universe.index_code, source_name, symbols)
        last = store.last_raw_dates(conn, source_name, [r.instrument_id for r in refs])
        run_id = store.start_run(
            conn, job=JOB_RECHECK, source=source_name, mode="manual", requested_start=None,
            requested_end=max(last.values(), default=None), symbols_requested=len(refs),
            code_version=code_version(), config_hash=config.ingestion_hash(),
            params={"symbols": list(symbols) if symbols else None})
        summary = RunSummary(run_id, JOB_RECHECK, "manual", "running", max(last.values(), default=None),
                             requested=len(refs))
        try:
            for ref in refs:
                if ref.instrument_id not in last:
                    continue
                with conn.transaction():
                    raw = store.read_raw(conn, ref.instrument_id, source_name)
                    issues, checked = assess_and_rebuild(
                        conn, config, source_name, run_id, ref.instrument_id, raw, cal,
                        raw["trade_date"].iat[0], last[ref.instrument_id])
                    failed = Counter(i.check for i in issues)
                    store.add_check_counts(conn, run_id, checked, failed)
                    store.record_item(conn, run_id, ref.instrument_id, status="succeeded",
                                      quarantined=len({i.trade_date for i in issues if i.quarantined}))
                summary.succeeded += 1
                summary.issues.update((i.check, i.severity) for i in issues)
            summary.status = "succeeded"
            store.finish_run(conn, run_id, "succeeded")
        except BaseException as exc:
            store.finish_run(conn, run_id, "failed", f"{type(exc).__name__}: {exc}")
            raise
        return summary
    finally:
        store.unlock(conn, lock_name)


def accept_issue(conn: psycopg.Connection, config: AppConfig, issue_id: int, note: str) -> RunSummary:
    """Record a human decision that a quarantined row is real, then rebuild that instrument."""
    row = conn.execute(
        "SELECT d.check_name, d.status, i.symbol, d.source FROM dq_issue d JOIN instrument i USING (instrument_id) "
        "WHERE d.dq_issue_id = %s", (issue_id,)).fetchone()
    if row is None:
        raise IssueNotAcceptable(f"no dq_issue {issue_id}")
    check, status, symbol, source_name = row
    if check in dq.NOT_ACCEPTABLE:
        raise IssueNotAcceptable(f"{check} issues cannot be accepted: the clean layer cannot hold that row")
    if status != "open":
        raise IssueNotAcceptable(f"issue {issue_id} is already {status}")
    conn.execute(
        "UPDATE dq_issue SET status = 'accepted', resolved_at = now(), resolution_note = %s "
        "WHERE dq_issue_id = %s", (note, issue_id))
    return recheck(conn, config, source_name, symbols=[symbol])
