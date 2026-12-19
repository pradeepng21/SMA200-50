"""Database reads and writes for the engine."""

from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass
from datetime import date
from uuid import UUID

import numpy as np
import pandas as pd
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from trendpipe.engine.core import EngineResult


@dataclass(frozen=True)
class Universe:
    snapshot_id: int
    instrument_ids: list[int]     # sorted: the engine's column order
    benchmark_id: int


def current_universe(conn: psycopg.Connection, index_code: str, benchmark_symbol: str) -> Universe:
    row = conn.execute(
        "SELECT universe_snapshot_id FROM universe_snapshot WHERE index_code = %s ORDER BY as_of_date DESC LIMIT 1",
        (index_code,)).fetchone()
    if row is None:
        raise LookupError(f"no {index_code} snapshot loaded; run `trendpipe init`")
    return universe_of_snapshot(conn, row[0], benchmark_symbol)


def universe_of_snapshot(conn: psycopg.Connection, snapshot_id: int, benchmark_symbol: str) -> Universe:
    ids = [r[0] for r in conn.execute(
        "SELECT instrument_id FROM universe_snapshot_member WHERE universe_snapshot_id = %s ORDER BY instrument_id",
        (snapshot_id,))]
    bench = conn.execute("SELECT instrument_id FROM instrument WHERE symbol = %s", (benchmark_symbol,)).fetchone()
    if bench is None:
        raise LookupError(f"benchmark {benchmark_symbol!r} is not in the instrument master")
    return Universe(snapshot_id, ids, bench[0])


_BAR_COLUMNS = ["instrument_id", "trade_date", "adj_open", "adj_close"]

# Floats must parse to exactly the value PostgreSQL holds; otherwise the batch path (CSV)
# and the incremental path (driver) would see different inputs. pandas 3 parses exactly
# by default and deprecates the option; pandas 2 needs it asked for.
_EXACT_FLOATS = {"float_precision": "round_trip"} if int(pd.__version__.split(".")[0]) < 3 else {}


def load_bars(conn: psycopg.Connection, instrument_ids: list[int], until: date | None = None) -> pd.DataFrame:
    """All clean bars for the instruments, up to `until`. Streamed with COPY: about 150k
    rows for the real universe, so row-at-a-time fetching would dominate the load time."""
    q = sql.SQL(
        "COPY (SELECT instrument_id, trade_date, adj_open, adj_close FROM bar_daily "
        "WHERE instrument_id = ANY({ids}) {until} ORDER BY instrument_id, trade_date) TO STDOUT (FORMAT csv)"
    ).format(
        ids=sql.Literal(instrument_ids),
        until=sql.SQL("AND trade_date <= {}").format(sql.Literal(until)) if until else sql.SQL(""),
    )
    buf = io.BytesIO()
    with conn.cursor() as cur, cur.copy(q) as cp:
        for chunk in cp:
            buf.write(chunk)
    buf.seek(0)
    df = pd.read_csv(buf, names=_BAR_COLUMNS, dtype={"instrument_id": "int64", "adj_open": "float64",
                                                     "adj_close": "float64"}, parse_dates=["trade_date"],
                     **_EXACT_FLOATS)
    df["trade_date"] = df["trade_date"].dt.date
    return df


def load_tails(conn: psycopg.Connection, instrument_ids: list[int], through: date, n: int) -> pd.DataFrame:
    """The last n clean bars per instrument up to `through`: the incremental window."""
    rows = conn.execute(
        """
        SELECT i.id, b.trade_date, b.adj_open, b.adj_close
        FROM unnest(%s::int[]) AS i(id)
        CROSS JOIN LATERAL (
            SELECT trade_date, adj_open, adj_close FROM bar_daily
            WHERE instrument_id = i.id AND trade_date <= %s
            ORDER BY trade_date DESC LIMIT %s) b
        ORDER BY 1, 2
        """,
        (instrument_ids, through, n)).fetchall()
    return pd.DataFrame(rows, columns=_BAR_COLUMNS).astype({"adj_open": "float64", "adj_close": "float64"})


def bar_counts(conn: psycopg.Connection, instrument_ids: list[int], through: date) -> dict[int, int]:
    return dict(conn.execute(
        "SELECT instrument_id, count(*) FROM bar_daily WHERE instrument_id = ANY(%s) AND trade_date <= %s "
        "GROUP BY 1", (instrument_ids, through)).fetchall())


def panel_dates_after(conn: psycopg.Connection, instrument_ids: list[int], after: date,
                      through: date | None) -> list[date]:
    rows = conn.execute(
        "SELECT DISTINCT trade_date FROM bar_daily WHERE instrument_id = ANY(%s) AND trade_date > %s "
        "AND (%s::date IS NULL OR trade_date <= %s) ORDER BY 1",
        (instrument_ids, after, through, through)).fetchall()
    return [r[0] for r in rows]


def data_watermark(conn: psycopg.Connection, instrument_ids: list[int], until: date | None,
                   result: EngineResult) -> dict:
    """What the run read: enough to tell whether the same inputs would be read again."""
    row = conn.execute(
        "SELECT max(trade_date), count(*), max(raw_ingestion_run_id), max(built_by_run_id) FROM bar_daily "
        "WHERE instrument_id = ANY(%s) AND (%s::date IS NULL OR trade_date <= %s)",
        (instrument_ids, until, until)).fetchone()
    p = result.panel
    digest = hashlib.sha256()
    for arr in (p.dates.astype("int64"), p.instrument_ids, p.adj_open, p.adj_close, p.bench_close):
        digest.update(np.ascontiguousarray(arr).tobytes())
    return {"through": str(row[0]), "bars": row[1], "max_raw_ingestion_run_id": row[2],
            "max_clean_build_run_id": row[3], "input_sha256": digest.hexdigest()}


# ---------------------------------------------------------------- runs

def create_run(conn: psycopg.Connection, *, run_type: str, strategy: str, config: dict, config_hash: str,
               code_version: str, universe_snapshot_id: int, consumer_group: str | None = None,
               live_start: date | None = None) -> UUID:
    row = conn.execute(
        "INSERT INTO strategy_run (run_type, strategy, config, config_hash, code_version, universe_snapshot_id, "
        "consumer_group, live_start) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING run_id",
        (run_type, strategy, Jsonb(config), config_hash, code_version, universe_snapshot_id, consumer_group,
         live_start)).fetchone()
    assert row is not None
    return row[0]


def update_running(conn: psycopg.Connection, run_id: UUID, *, start: date, end: date, watermark: dict,
                   metrics: dict) -> None:
    """Record what a run has covered so far without finishing it (a live run)."""
    conn.execute(
        "UPDATE strategy_run SET start_date = %s, end_date = %s, data_watermark = %s, metrics = %s "
        "WHERE run_id = %s", (start, end, Jsonb(watermark), Jsonb(metrics), run_id))


def weights_at(conn: psycopg.Connection, run_id: UUID, table: str, column: str, decision_date: date,
               instrument_ids: list[int]) -> np.ndarray:
    """A run's weights on one decision date, as a vector in instrument order (absent = 0)."""
    assert (table, column) in {("target_weight", "target_weight"), ("position", "weight")}
    date_col = "trade_date" if table == "target_weight" else "decision_date"
    rows = dict(conn.execute(
        f"SELECT instrument_id, {column} FROM {table} WHERE run_id = %s AND {date_col} = %s",
        (run_id, decision_date)).fetchall())
    return np.array([float(rows.get(i, 0.0)) for i in instrument_ids])


def finish_run(conn: psycopg.Connection, run_id: UUID, *, status: str, start: date | None = None,
               end: date | None = None, watermark: dict | None = None, metrics: dict | None = None,
               error: str | None = None) -> None:
    conn.execute(
        "UPDATE strategy_run SET status = %s, finished_at = now(), start_date = COALESCE(%s, start_date), "
        "end_date = COALESCE(%s, end_date), data_watermark = COALESCE(%s, data_watermark), "
        "metrics = COALESCE(%s, metrics), error = %s WHERE run_id = %s",
        (status, start, end, Jsonb(watermark) if watermark else None, Jsonb(metrics) if metrics else None,
         error, run_id))


@dataclass(frozen=True)
class RunInfo:
    run_id: UUID
    run_type: str
    status: str
    config_hash: str
    code_version: str
    universe_snapshot_id: int
    end_date: date | None
    metrics: dict


def read_run(conn: psycopg.Connection, run_id: UUID | str) -> RunInfo:
    row = conn.execute(
        "SELECT run_id, run_type, status, config_hash, code_version, universe_snapshot_id, end_date, metrics "
        "FROM strategy_run WHERE run_id = %s", (str(run_id),)).fetchone()
    if row is None:
        raise LookupError(f"no strategy run {run_id}")
    return RunInfo(*row)


def last_nav(conn: psycopg.Connection, run_id: UUID, on: date) -> tuple[float, float]:
    row = conn.execute("SELECT nav_gross, nav_net FROM portfolio_daily WHERE run_id = %s AND trade_date = %s",
                       (run_id, on)).fetchone()
    if row is None:
        raise LookupError(f"run {run_id} has no portfolio row for {on}")
    return float(row[0]), float(row[1])


# ---------------------------------------------------------------- outputs

def _copy_frame(conn: psycopg.Connection, table: str, df: pd.DataFrame) -> None:
    """COPY a frame in CSV. Floats are written with repr, which round-trips exactly, so a
    value read back is bit-identical to the one computed."""
    if df.empty:
        return
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="", float_format=None)
    with conn.cursor() as cur, cur.copy(
            f"COPY {table} ({', '.join(df.columns)}) FROM STDIN (FORMAT csv, NULL '')") as cp:
        cp.write(buf.getvalue())


_BLOCK_CELLS = 250_000   # date x instrument cells per COPY block: bounds memory, whatever the universe size


def write_outputs(conn: psycopg.Connection, run_id: UUID, result: EngineResult, rows: np.ndarray,
                  nav_gross: np.ndarray, nav_net: np.ndarray) -> dict[str, int]:
    """Write signals, targets and P&L for the panel rows selected by `rows`, in blocks of
    dates, so memory stays flat however long the history or wide the universe.

    nav_gross and nav_net are aligned with `rows`.
    """
    per_block = max(1, _BLOCK_CELLS // max(1, len(result.panel.instrument_ids)))
    totals = {"signal": 0, "target_weight": 0, "portfolio_daily": 0}
    for start in range(0, len(rows), per_block):
        part = slice(start, start + per_block)
        written = _write_block(conn, run_id, result, rows[part], nav_gross[part], nav_net[part])
        for k, v in written.items():
            totals[k] += v
    return totals


def _write_block(conn: psycopg.Connection, run_id: UUID, result: EngineResult, rows: np.ndarray,
                 nav_gross: np.ndarray, nav_net: np.ndarray) -> dict[str, int]:
    p, f = result.panel, result.features
    dates = p.dates[rows].astype("datetime64[D]").astype(str)
    T, N = len(rows), len(p.instrument_ids)
    date_grid = np.repeat(dates, N)
    id_grid = np.tile(p.instrument_ids, T)

    nb = f.n_bars[rows].ravel()
    seen = ~np.isnan(nb)          # from each instrument's first bar on
    signal = pd.DataFrame({
        "run_id": str(run_id), "trade_date": date_grid[seen], "instrument_id": id_grid[seen],
        "n_bars": nb[seen].astype("int64"), "sma_fast": f.sma_fast[rows].ravel()[seen],
        "sma_slow": f.sma_slow[rows].ravel()[seen], "signal": result.signal[rows].ravel()[seen].astype("int8"),
    })
    target_flat = result.target[rows].ravel()
    held = target_flat > 0
    target = pd.DataFrame({
        "run_id": str(run_id), "trade_date": date_grid[held], "instrument_id": id_grid[held],
        "vol_20d": f.vol[rows].ravel()[held], "raw_weight": result.raw_weight[rows].ravel()[held],
        "target_weight": target_flat[held],
    })
    pnl = result.pnl
    daily = pd.DataFrame({
        "run_id": str(run_id), "trade_date": dates,
        "gross_return": pnl.gross[rows], "cost_return": pnl.cost[rows], "net_return": pnl.net[rows],
        "turnover": pnl.turnover[rows], "gross_exposure": pnl.exposure[rows],
        "cash_weight": np.maximum(1.0 - pnl.exposure[rows], 0.0), "n_long": pnl.n_long[rows],
        "nav_gross": nav_gross, "nav_net": nav_net, "benchmark_return": pnl.benchmark[rows],
    })
    _copy_frame(conn, "signal", signal)
    _copy_frame(conn, "target_weight", target)
    _copy_frame(conn, "portfolio_daily", daily)
    return {"signal": len(signal), "target_weight": len(target), "portfolio_daily": len(daily)}


def read_daily(conn: psycopg.Connection, run_id: UUID) -> pd.DataFrame:
    rows = conn.execute(
        "SELECT trade_date, gross_return, net_return, turnover, benchmark_return, n_long FROM portfolio_daily "
        "WHERE run_id = %s ORDER BY trade_date", (run_id,)).fetchall()
    return pd.DataFrame(rows, columns=["trade_date", "gross", "net", "turnover", "benchmark", "n_long"])
