"""Scale test: runtime and peak memory of the engine, on the real universe and on a
synthetic one of any size.

Each dataset runs twice. The first pass is timed with tracing off. The second runs
under tracemalloc, which records every Python and NumPy allocation, to get the peak.
Timing under tracemalloc would be distorted, hence the two passes.

Phases:
    load      read clean bars and pivot them into the panel (real data); generate it (synthetic)
    features  per-instrument rolling windows (one loop over instruments)
    signals   signals, sizing and P&L: whole-panel array operations
    persist   COPY of every output row into temporary copies of the output tables:
              the same cost, without touching real data
"""

from __future__ import annotations

import time
import tracemalloc
from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import psycopg

from trendpipe.config import AppConfig, StrategyParams
from trendpipe.engine import store
from trendpipe.engine.core import (EngineResult, Panel, build_panel, panel_features, portfolio_pnl, signals,
                                   target_weights)

_NULL_RUN = "00000000-0000-0000-0000-000000000000"


@dataclass(frozen=True)
class BenchResult:
    shape: str
    seconds: dict[str, float]
    peak_mb: float
    output_rows: dict[str, int]


def synthetic_panel(n_symbols: int, n_days: int, seed: int = 0, missing: float = 0.005) -> Panel:
    """Random-walk universe with a few missing bars and some late listings."""
    rng = np.random.default_rng(seed)
    drift = rng.normal(0.0003, 0.0005, n_symbols)
    vol = rng.uniform(0.01, 0.03, n_symbols)
    close = 100 * np.exp(np.cumsum(rng.normal(drift, vol, (n_days, n_symbols)), axis=0))
    open_ = close * np.exp(rng.normal(0, 0.003, (n_days, n_symbols)))
    gaps = rng.random((n_days, n_symbols)) < missing
    listing = rng.integers(0, n_days // 3, n_symbols) * (rng.random(n_symbols) < 0.2)
    gaps |= np.arange(n_days)[:, None] < listing[None, :]
    close[gaps] = np.nan
    open_[gaps] = np.nan
    bench = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, n_days)))
    dates = np.busday_offset("2015-01-01", np.arange(n_days), roll="forward").astype("datetime64[D]")
    return Panel(dates, np.arange(1, n_symbols + 1, dtype=np.int64),
                 np.ascontiguousarray(open_), np.ascontiguousarray(close), bench)


def real_loader(conn: psycopg.Connection, config: AppConfig) -> Callable[[], Panel]:
    def load() -> Panel:
        uni = store.current_universe(conn, config.universe.index_code, config.universe.benchmark)
        bars = store.load_bars(conn, uni.instrument_ids + [uni.benchmark_id])
        universe = bars[bars["instrument_id"] != uni.benchmark_id]
        bench = bars.loc[bars["instrument_id"] == uni.benchmark_id, ["trade_date", "adj_close"]]
        return build_panel(universe, uni.instrument_ids, bench)
    return load


def _one_pass(p: StrategyParams, load: Callable[[], Panel], conn: psycopg.Connection | None):
    seconds: dict[str, float] = {}
    t = time.perf_counter()
    panel = load()
    seconds["load"] = time.perf_counter() - t

    t = time.perf_counter()
    f = panel_features(panel, p)
    seconds["features"] = time.perf_counter() - t

    t = time.perf_counter()
    sig = signals(f, p)
    raw, target = target_weights(sig, f.vol, p.max_weight)
    pnl = portfolio_pnl(panel, target, p.cost_bps)
    nav_g, nav_n = np.cumprod(1 + pnl.gross), np.cumprod(1 + pnl.net)
    seconds["signals"] = time.perf_counter() - t

    rows: dict[str, int] = {}
    if conn is not None:
        t = time.perf_counter()
        result = EngineResult(panel, f, sig, raw, target, pnl)
        with conn.transaction(force_rollback=True):
            for table in ("signal", "target_weight", "portfolio_daily"):
                # A temp table of the same name shadows the real one for this session.
                conn.execute(f"CREATE TEMP TABLE {table} (LIKE public.{table}) ON COMMIT DROP")
            rows = store.write_outputs(conn, _NULL_RUN, result, np.arange(len(panel.dates)), nav_g, nav_n)
        seconds["persist"] = time.perf_counter() - t
    T, N = panel.adj_close.shape
    shape = f"{N} instruments x {T} sessions = {int((~np.isnan(panel.adj_close)).sum()):,} bars"
    return seconds, rows, shape


def run_bench(p: StrategyParams, load: Callable[[], Panel], conn: psycopg.Connection | None) -> BenchResult:
    seconds, rows, shape = _one_pass(p, load, conn)
    tracemalloc.start()
    try:
        _one_pass(p, load, conn)
        peak = tracemalloc.get_traced_memory()[1] / 2**20
    finally:
        tracemalloc.stop()
    seconds["total"] = sum(seconds.values())
    return BenchResult(shape, seconds, peak, rows)
