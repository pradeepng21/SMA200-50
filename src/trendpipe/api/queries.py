"""SQL behind each endpoint. Every function takes a connection and returns plain data."""

from __future__ import annotations

from datetime import date
from uuid import UUID

import numpy as np
import psycopg
from psycopg.rows import dict_row

from trendpipe.engine.metrics import summarize


class NotFound(LookupError):
    pass


_RUN_COLUMNS = ("run_id, run_type, status, strategy, config_hash, code_version, start_date, end_date, live_start, "
                "started_at, finished_at, metrics, data_watermark")


def _dicts(conn: psycopg.Connection, sql: str, params: tuple | dict = ()) -> list[dict]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def resolve_run(conn: psycopg.Connection, run_id: UUID | None) -> dict:
    """The requested run, or by default the running live run, else the latest successful backtest."""
    if run_id is not None:
        rows = _dicts(conn, f"SELECT {_RUN_COLUMNS} FROM strategy_run WHERE run_id = %s", (run_id,))
        if not rows:
            raise NotFound(f"no strategy run {run_id}")
        return rows[0]
    rows = _dicts(conn, f"""
        SELECT {_RUN_COLUMNS} FROM strategy_run
        WHERE (run_type = 'live_sim' AND status = 'running') OR (run_type = 'backtest' AND status = 'succeeded')
        ORDER BY (run_type = 'live_sim') DESC, COALESCE(finished_at, started_at) DESC
        LIMIT 1""")
    if not rows:
        raise NotFound("no runs yet: run `trendpipe backtest` (or start the consumer and replay)")
    return rows[0]


def list_runs(conn: psycopg.Connection, limit: int) -> list[dict]:
    return _dicts(conn, f"SELECT {_RUN_COLUMNS} FROM strategy_run ORDER BY started_at DESC LIMIT %s", (limit,))


def signals_on(conn: psycopg.Connection, run_id: UUID, d: date, only_long: bool) -> list[dict]:
    return _dicts(conn, """
        SELECT i.symbol, s.instrument_id, s.signal, s.n_bars, s.sma_fast, s.sma_slow,
               t.vol_20d, t.raw_weight, t.target_weight
        FROM signal s
        JOIN instrument i USING (instrument_id)
        LEFT JOIN target_weight t ON t.run_id = s.run_id AND t.trade_date = s.trade_date
                                 AND t.instrument_id = s.instrument_id
        WHERE s.run_id = %(run)s AND s.trade_date = %(d)s AND (NOT %(only_long)s OR s.signal = 1)
        ORDER BY t.target_weight DESC NULLS LAST, i.symbol""",
                  {"run": run_id, "d": d, "only_long": only_long})


def nearest_sessions(conn: psycopg.Connection, run_id: UUID, d: date) -> tuple[date | None, date | None]:
    row = conn.execute("""
        SELECT (SELECT max(trade_date) FROM portfolio_daily WHERE run_id = %(run)s AND trade_date < %(d)s),
               (SELECT min(trade_date) FROM portfolio_daily WHERE run_id = %(run)s AND trade_date > %(d)s)""",
                       {"run": run_id, "d": d}).fetchone()
    return row[0], row[1]


def latest_positions(conn: psycopg.Connection, run: dict) -> tuple[date | None, str, list[dict]]:
    """Live runs: positions after risk checks. Backtests: targets, which equal positions there."""
    if run["run_type"] == "live_sim":
        d = conn.execute("SELECT max(decision_date) FROM position WHERE run_id = %s", (run["run_id"],)).fetchone()[0]
        if d is not None and d >= run["live_start"]:
            rows = _dicts(conn, """
                SELECT i.symbol, p.instrument_id, p.weight FROM position p JOIN instrument i USING (instrument_id)
                WHERE p.run_id = %s AND p.decision_date = %s ORDER BY p.weight DESC, i.symbol""",
                          (run["run_id"], d))
            return d, "position", rows
    d = run["end_date"]
    rows = _dicts(conn, """
        SELECT i.symbol, t.instrument_id, t.target_weight AS weight FROM target_weight t
        JOIN instrument i USING (instrument_id)
        WHERE t.run_id = %s AND t.trade_date = %s ORDER BY t.target_weight DESC, i.symbol""", (run["run_id"], d))
    return d, "target_weight", rows


def pnl_rows(conn: psycopg.Connection, run_id: UUID, start: date | None, end: date | None) -> list[dict]:
    return _dicts(conn, """
        SELECT trade_date, gross_return, cost_return, net_return, turnover, gross_exposure, n_long,
               nav_gross, nav_net, benchmark_return
        FROM portfolio_daily
        WHERE run_id = %(run)s AND (%(start)s::date IS NULL OR trade_date >= %(start)s)
                               AND (%(end)s::date IS NULL OR trade_date <= %(end)s)
        ORDER BY trade_date""", {"run": run_id, "start": start, "end": end})


def pnl_summary(rows: list[dict]) -> dict:
    """Statistics over the requested window, compounded from the daily returns."""
    dates = np.array([r["trade_date"] for r in rows], dtype="datetime64[D]")
    gross = np.array([r["gross_return"] for r in rows], dtype="float64")
    net = np.array([r["net_return"] for r in rows], dtype="float64")
    bench = np.array([np.nan if r["benchmark_return"] is None else r["benchmark_return"] for r in rows])
    stats = summarize(net, dates) if len(rows) > 1 else {"volatility": None, "sharpe": None, "max_drawdown": 0.0}
    return {
        "sessions": len(rows),
        "total_return_gross": float(np.prod(1 + gross) - 1),
        "total_return_net": float(np.prod(1 + net) - 1),
        "total_return_benchmark": float(np.prod(1 + np.nan_to_num(bench)) - 1) if not np.isnan(bench).all() else None,
        "volatility_net": stats.get("volatility"),
        "sharpe_net": stats.get("sharpe"),
        "max_drawdown_net": stats["max_drawdown"],
        "costs": float(sum(r["cost_return"] for r in rows)),
    }


# ---------------------------------------------------------------- health

def consumer_health(conn: psycopg.Connection, group: str) -> dict | None:
    rows = _dicts(conn, """
        SELECT h.consumer_group, h.run_id, h.last_session, h.lag, h.messages_consumed, h.host,
               h.updated_at AS heartbeat_at, extract(epoch FROM now() - h.updated_at) AS heartbeat_age_s,
               s.trade_date AS last_processed_session, s.processed_at AS last_processed_at, s.status AS last_status,
               (SELECT count(*) FROM outbox o WHERE o.run_id = h.run_id AND o.published_at IS NULL) AS outbox_pending,
               (SELECT count(*) FROM order_intent o WHERE o.run_id = h.run_id AND o.status = 'rejected') AS orders_rejected
        FROM consumer_heartbeat h
        LEFT JOIN LATERAL (SELECT trade_date, processed_at, status FROM stream_session
                           WHERE run_id = h.run_id ORDER BY trade_date DESC LIMIT 1) s ON true
        WHERE h.consumer_group = %s""", (group,))
    if not rows:
        return None
    r = rows[0]
    r["heartbeat_age_s"] = round(float(r["heartbeat_age_s"]), 1)
    return r


def data_health(conn: psycopg.Connection) -> dict:
    last_bar = conn.execute("SELECT max(trade_date), count(DISTINCT instrument_id) FROM bar_daily").fetchone()
    ingest = _dicts(conn, """
        SELECT ingestion_run_id, job, mode, status, started_at, finished_at, rows_inserted, rows_quarantined,
               symbols_failed, error
        FROM ingestion_run WHERE job = 'bars_daily' ORDER BY started_at DESC LIMIT 1""")
    return {"last_bar_date": last_bar[0], "instruments_with_bars": last_bar[1],
            "last_ingestion": ingest[0] if ingest else None}


def dq_health(conn: psycopg.Connection, latest: int = 5) -> dict:
    by_check = _dicts(conn, """
        SELECT check_name, severity, quarantined, count(*) AS issues, count(DISTINCT symbol) AS symbols
        FROM v_dq_open GROUP BY 1, 2, 3 ORDER BY quarantined DESC, issues DESC""")
    recent = _dicts(conn, """
        SELECT dq_issue_id, symbol, trade_date, check_name, severity, message FROM v_dq_open
        WHERE quarantined ORDER BY last_seen_at DESC, trade_date DESC LIMIT %s""", (latest,))
    return {
        "open_issues": sum(r["issues"] for r in by_check),
        "quarantined_rows": sum(r["issues"] for r in by_check if r["quarantined"]),
        "by_check": by_check,
        "latest_quarantined": recent,
    }
