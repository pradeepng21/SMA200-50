"""The HTTP API: read-only views of runs, signals, positions, P&L and health.

Every endpoint reads PostgreSQL only. The consumer writes its lag and heartbeat there, so
/health needs no broker access. Connections come from a pool and are opened read-only
with a statement timeout: the API cannot change data, and a slow query cannot hang it.

Run selection: `?run_id=` picks a run. By default it is the running live run, or if
there is none, the latest successful backtest. Every response names its run, config hash
and code version.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from contextlib import asynccontextmanager
from datetime import date, datetime, timezone
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse
from psycopg_pool import ConnectionPool, PoolTimeout

from trendpipe import __version__
from trendpipe.api import queries as q
from trendpipe.api.models import (Health, PnlResponse, PositionsResponse, RunInfo, RunSummary, SignalRow,
                                  SignalsResponse)
from trendpipe.config import AppConfig, Settings
from trendpipe.versioning import code_version

log = logging.getLogger("trendpipe.api")


def connection_kwargs(config: AppConfig) -> dict:
    return {
        "autocommit": True,
        "application_name": "trendpipe-api",
        "connect_timeout": 3,
        "options": f"-c default_transaction_read_only=on -c statement_timeout={config.api.statement_timeout_ms}",
    }


# ---------------------------------------------------------------- dependencies

def get_conn(request: Request) -> Iterator[psycopg.Connection]:
    try:
        with request.app.state.pool.connection(timeout=2.0) as conn:
            yield conn
    except PoolTimeout as exc:
        raise HTTPException(503, "database unavailable") from exc


def get_conn_or_none(request: Request) -> Iterator[psycopg.Connection | None]:
    """For /health, which must answer even when the database does not."""
    pool: ConnectionPool = request.app.state.pool
    try:
        conn = pool.getconn(timeout=2.0)
    except (PoolTimeout, psycopg.OperationalError) as exc:
        request.state.db_error = str(exc) or type(exc).__name__
        yield None
        return
    try:
        yield conn
    finally:
        pool.putconn(conn)


def _run_info(run: dict) -> RunInfo:
    return RunInfo(**{k: run[k] for k in RunInfo.model_fields})


def _iso(d: date | None) -> str | None:
    return d.isoformat() if d else None


# ---------------------------------------------------------------- app

def create_app(settings: Settings, config: AppConfig) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        pool = ConnectionPool(settings.database_url, min_size=1, max_size=8, kwargs=connection_kwargs(config),
                              check=ConnectionPool.check_connection, open=False, name="api")
        pool.open(wait=False)          # start even if the database is down: /health will say so
        app.state.pool = pool
        log.info("api started", extra={"code_version": code_version()})
        try:
            yield
        finally:
            pool.close()

    app = FastAPI(
        title="trendpipe",
        version=__version__,
        description="NIFTY 50 SMA trend strategy: signals, positions, P&L and pipeline health. Read-only.",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def log_requests(request: Request, call_next):
        t0 = time.perf_counter()
        response = await call_next(request)
        log.info("request", extra={"method": request.method, "path": request.url.path,
                                   "query": str(request.url.query) or None, "status": response.status_code,
                                   "ms": round((time.perf_counter() - t0) * 1000, 1)})
        return response

    @app.exception_handler(q.NotFound)
    async def not_found(_: Request, exc: q.NotFound):
        return JSONResponse({"detail": str(exc)}, status_code=404)

    @app.exception_handler(psycopg.OperationalError)
    async def db_down(_: Request, exc: psycopg.OperationalError):
        log.error("database error", extra={"error": str(exc)})
        return JSONResponse({"detail": "database unavailable"}, status_code=503)

    @app.get("/", include_in_schema=False)
    def root():
        return RedirectResponse("/docs")

    # ------------------------------------------------------------ runs

    @app.get("/runs", response_model=list[RunSummary], summary="Recent strategy runs, newest first")
    def runs(limit: int = Query(20, ge=1, le=200), conn=Depends(get_conn)):
        return q.list_runs(conn, limit)

    @app.get("/runs/{run_id}", response_model=RunSummary, summary="One run: config hash, code version, "
                                                                  "data watermark, metrics")
    def run(run_id: UUID, conn=Depends(get_conn)):
        return q.resolve_run(conn, run_id)

    # ------------------------------------------------------------ the required endpoints

    @app.get("/signals/{trade_date}", response_model=SignalsResponse,
             summary="Signals and target weights decided at the close of trade_date")
    def signals(trade_date: date, run_id: UUID | None = None,
                only_long: bool = Query(False, description="return only names with signal = 1"),
                conn=Depends(get_conn)):
        r = q.resolve_run(conn, run_id)
        if conn.execute("SELECT 1 FROM portfolio_daily WHERE run_id = %s AND trade_date = %s",
                        (r["run_id"], trade_date)).fetchone() is None:
            before, after = q.nearest_sessions(conn, r["run_id"], trade_date)
            raise HTTPException(404, {"message": f"{trade_date} is not a session of run {r['run_id']}",
                                      "previous_session": _iso(before), "next_session": _iso(after)})
        rows = q.signals_on(conn, r["run_id"], trade_date, only_long)
        return SignalsResponse(run=_run_info(r), trade_date=trade_date,
                               longs=sum(1 for x in rows if x["signal"] == 1),
                               gross_target=float(sum(x["target_weight"] or 0.0 for x in rows)),
                               signals=[SignalRow(**x) for x in rows])

    @app.get("/positions/latest", response_model=PositionsResponse,
             summary="The latest positions: after risk checks for a live run, targets for a backtest")
    def positions(run_id: UUID | None = None, conn=Depends(get_conn)):
        r = q.resolve_run(conn, run_id)
        d, source, rows = q.latest_positions(conn, r)
        if d is None:
            raise HTTPException(404, f"run {r['run_id']} has no positions yet")
        gross = float(sum(x["weight"] for x in rows))
        return PositionsResponse(run=_run_info(r), decision_date=d, source=source, gross_exposure=gross,
                                 cash=max(0.0, 1.0 - gross), positions=rows)

    @app.get("/pnl", response_model=PnlResponse, summary="Daily P&L, gross and net of costs, with a window summary")
    def pnl(start: date | None = Query(None, description="first session, inclusive"),
            end: date | None = Query(None, description="last session, inclusive"),
            run_id: UUID | None = None, conn=Depends(get_conn)):
        if start and end and start > end:
            raise HTTPException(422, "start must not be after end")
        r = q.resolve_run(conn, run_id)
        rows = q.pnl_rows(conn, r["run_id"], start, end)
        if not rows:
            raise HTTPException(404, f"run {r['run_id']} has no sessions between {start} and {end}")
        return PnlResponse(run=_run_info(r), start=rows[0]["trade_date"], end=rows[-1]["trade_date"],
                           summary=q.pnl_summary(rows), daily=rows)

    @app.get("/health", response_model=Health, summary="Database, consumer lag and heartbeat, last processed "
                                                        "bar, data-quality failures")
    def health(request: Request, response: Response, conn=Depends(get_conn_or_none)):
        now = datetime.now(timezone.utc)
        if conn is None:
            response.status_code = 503
            error = getattr(request.state, "db_error", "unreachable")
            return Health(status="down", reasons=[f"database unavailable: {error}"], checked_at=now,
                          database={"ok": False, "error": error}, consumer=None, data={}, data_quality={})
        t0 = time.perf_counter()
        conn.execute("SELECT 1")
        latency = round((time.perf_counter() - t0) * 1000, 1)
        consumer = q.consumer_health(conn, config.stream.consumer_group)
        data = q.data_health(conn)
        dq = q.dq_health(conn)

        reasons: list[str] = []
        if consumer is None:
            reasons.append(f"no heartbeat from consumer group {config.stream.consumer_group!r}")
        else:
            if consumer["heartbeat_age_s"] > config.api.heartbeat_stale_seconds:
                reasons.append(f"consumer heartbeat is {consumer['heartbeat_age_s']:.0f}s old "
                               f"(limit {config.api.heartbeat_stale_seconds:.0f}s)")
            if consumer["lag"] is not None and consumer["lag"] > config.api.max_lag:
                reasons.append(f"consumer lag {consumer['lag']} > {config.api.max_lag} messages")
        last = data["last_ingestion"]
        if last and last["status"] in ("failed", "partial"):
            reasons.append(f"last ingestion run {last['ingestion_run_id']} {last['status']}")
        # Quarantined rows are reported, not counted as degraded: they are expected, and
        # each one is waiting for a decision (see docs/data_quality.md).
        return Health(status="degraded" if reasons else "ok", reasons=reasons, checked_at=now,
                      database={"ok": True, "latency_ms": latency}, consumer=consumer, data=data,
                      data_quality=dq)

    return app
