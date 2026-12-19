"""Compare the stored outputs of two runs over the dates both cover.

The demo check: a live run that was killed and restarted against the batch backtest of
the same data. Every row is compared exactly (SQL EXCEPT, both ways).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

import psycopg

_TABLES = {
    "signal": ("trade_date", "trade_date, instrument_id, n_bars, sma_fast, sma_slow, signal"),
    "target_weight": ("trade_date", "trade_date, instrument_id, vol_20d, raw_weight, target_weight"),
    "portfolio_daily": ("trade_date", "trade_date, gross_return, cost_return, net_return, turnover, "
                                      "gross_exposure, cash_weight, n_long, nav_gross, nav_net, benchmark_return"),
}


@dataclass(frozen=True)
class TableDiff:
    table: str
    rows_a: int
    rows_b: int
    differing: int


def compare_runs(conn: psycopg.Connection, run_a: str, run_b: str, since: date | None = None) -> list[TableDiff]:
    ends = dict(conn.execute("SELECT run_id::text, end_date FROM strategy_run WHERE run_id = ANY(%s::uuid[])",
                             ([run_a, run_b],)).fetchall())
    missing = {run_a, run_b} - set(ends)
    if missing:
        raise LookupError(f"no such run: {', '.join(sorted(missing))}")
    until = min(ends.values())
    out = []
    for table, (date_col, cols) in _TABLES.items():
        where = f"{date_col} <= %(until)s AND (%(since)s::date IS NULL OR {date_col} >= %(since)s)"
        q = f"""
            WITH a AS (SELECT {cols} FROM {table} WHERE run_id = %(a)s AND {where}),
                 b AS (SELECT {cols} FROM {table} WHERE run_id = %(b)s AND {where})
            SELECT (SELECT count(*) FROM a), (SELECT count(*) FROM b),
                   (SELECT count(*) FROM (SELECT * FROM a EXCEPT ALL SELECT * FROM b) x)
                 + (SELECT count(*) FROM (SELECT * FROM b EXCEPT ALL SELECT * FROM a) y)"""
        n_a, n_b, diff = conn.execute(q, {"a": run_a, "b": run_b, "until": until, "since": since}).fetchone()
        out.append(TableDiff(table, n_a, n_b, diff))
    return out
