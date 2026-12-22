"""Running the engine against the database: a batch backtest, and advancing a run by
one session at a time (the incremental path, which the stream consumer also uses)."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import date
from typing import Protocol
from uuid import UUID

import numpy as np
import pandas as pd
import psycopg
from psycopg.types.json import Jsonb

from trendpipe.config import AppConfig
from trendpipe.engine import store
from trendpipe.engine.core import EngineResult, build_panel, compute, portfolio_pnl, window_length
from trendpipe.engine.metrics import summarize
from trendpipe.versioning import code_version

log = logging.getLogger(__name__)


class RunMismatch(RuntimeError):
    """The run cannot be advanced with this config, or its history no longer lines up."""


@dataclass
class BacktestResult:
    run_id: UUID
    start: date
    end: date
    rows: dict[str, int]
    timings: dict[str, float]
    metrics: dict = field(default_factory=dict)


def _bench_frame(bars: pd.DataFrame, bench_id: int) -> pd.DataFrame:
    return bars.loc[bars["instrument_id"] == bench_id, ["trade_date", "adj_close"]]


def backtest(conn: psycopg.Connection, config: AppConfig, *, until: date | None = None,
             run_type: str = "backtest", live: tuple[str, date] | None = None) -> BacktestResult:
    """Batch: the whole history in one vectorised pass, persisted as one run.

    live=(consumer_group, live_start) seeds a live run instead: the batch covers history up
    to `until`, the run stays 'running', and the stream consumer extends it from there.
    """
    p = config.strategy
    timings: dict[str, float] = {}
    t0 = time.perf_counter()
    uni = store.current_universe(conn, config.universe.index_code, config.universe.benchmark)
    bars = store.load_bars(conn, uni.instrument_ids + [uni.benchmark_id], until)
    universe_bars = bars[bars["instrument_id"] != uni.benchmark_id]
    if universe_bars.empty:
        raise LookupError("no clean bars for the universe; run `trendpipe ingest` first")
    panel = build_panel(universe_bars, uni.instrument_ids, _bench_frame(bars, uni.benchmark_id))
    timings["load_s"] = time.perf_counter() - t0

    t1 = time.perf_counter()
    result = compute(panel, p)
    nav_gross = np.cumprod(1.0 + result.pnl.gross)
    nav_net = np.cumprod(1.0 + result.pnl.net)
    timings["compute_s"] = time.perf_counter() - t1

    t2 = time.perf_counter()

    def create_run() -> UUID:
        return store.create_run(conn, run_type=run_type, strategy=p.name, config=config.model_dump(mode="json"),
                                config_hash=p.config_hash(), code_version=code_version(),
                                universe_snapshot_id=uni.snapshot_id,
                                consumer_group=live[0] if live else None, live_start=live[1] if live else None)

    # A batch run is created first, so a failure is recorded against it. A live seed creates its
    # run inside the transaction that fills it: the consumer, `live status` and the API never see
    # a running live run without its history, and a consumer killed mid-seed leaves nothing
    # behind, so on restart it simply seeds again.
    run_id = None if live else create_run()
    try:
        with conn.transaction():
            if run_id is None:
                run_id = create_run()
            rows = store.write_outputs(conn, run_id, result, np.arange(len(panel.dates)), nav_gross, nav_net)
            timings["persist_s"] = time.perf_counter() - t2
            timings["total_s"] = time.perf_counter() - t0
            metrics = summary_metrics(result) | {"timings": {k: round(v, 3) for k, v in timings.items()},
                                                 "rows": rows}
            watermark = store.data_watermark(conn, uni.instrument_ids, until, result)
            if live:
                store.update_running(conn, run_id, start=_d(panel.dates[0]), end=_d(panel.dates[-1]),
                                     watermark=watermark, metrics=metrics)
            else:
                store.finish_run(conn, run_id, status="succeeded", start=_d(panel.dates[0]),
                                 end=_d(panel.dates[-1]), watermark=watermark, metrics=metrics)
    except BaseException as exc:
        if not live:
            store.finish_run(conn, run_id, status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    log.info("backtest finished", extra={"run_id": str(run_id), "rows": rows,
                                         "timings": {k: round(v, 3) for k, v in timings.items()}})
    return BacktestResult(run_id, _d(panel.dates[0]), _d(panel.dates[-1]), rows, timings, metrics)


def advance(conn: psycopg.Connection, config: AppConfig, run_id: UUID | str, *,
            through: date | None = None) -> list[date]:
    """Incremental: extend a run one session at a time, without recomputing history.

    Each step reads only the trailing window (window_length() bars per instrument),
    calls the same compute() as the batch, and keeps the last row. NAV continues from
    the stored previous NAV. One transaction per session.
    """
    p = config.strategy
    run = store.read_run(conn, run_id)
    if run.status != "succeeded":
        raise RunMismatch(f"run {run.run_id} is {run.status}; only a succeeded run can be advanced")
    if run.config_hash != p.config_hash():
        raise RunMismatch(f"run {run.run_id} was made with config {run.config_hash[:12]}…, "
                          f"current config is {p.config_hash()[:12]}…; start a new backtest")
    if run.end_date is None:
        raise RunMismatch(f"run {run.run_id} has no end date")
    uni = store.universe_of_snapshot(conn, run.universe_snapshot_id, config.universe.benchmark)
    ids = uni.instrument_ids
    new_dates = store.panel_dates_after(conn, ids, run.end_date, through)
    previous = run.end_date
    done: list[date] = []
    for d in new_dates:
        with conn.transaction():
            step(conn, config, run.run_id, ids, uni.benchmark_id, previous, d)
            conn.execute("UPDATE strategy_run SET end_date = %s WHERE run_id = %s", (d, run.run_id))
        previous = d
        done.append(d)
    if done:
        _refresh_metrics(conn, run.run_id, run.metrics)
        log.info("run advanced", extra={"run_id": str(run.run_id), "sessions": len(done),
                                        "through": done[-1].isoformat()})
    return done


class BarReader(Protocol):
    """Where an incremental step reads its trailing window from."""

    def tails(self, conn: psycopg.Connection, ids: list[int], through: date, n: int) -> pd.DataFrame: ...

    def counts(self, conn: psycopg.Connection, ids: list[int], through: date) -> dict[int, int]: ...


class CleanLayer:
    """The clean layer (bar_daily): what backtests and `advance` read."""

    def tails(self, conn, ids, through, n):
        return store.load_tails(conn, ids, through, n)

    def counts(self, conn, ids, through):
        return store.bar_counts(conn, ids, through)


def step(conn: psycopg.Connection, config: AppConfig, run_id: UUID, ids: list[int], bench_id: int,
         previous: date, d: date, *, bars: BarReader | None = None,
         executed: Callable[[date], np.ndarray] | None = None) -> EngineResult:
    """Compute and persist session d from the trailing window that ends at d.

    bars: where the window comes from (the clean layer, or the stream for a live run).
    executed: weights actually held for a decision date, when they can differ from the
        targets (the live run's risk checks may reject orders). P&L then uses them.
    """
    p = config.strategy
    reader = bars or CleanLayer()
    n = window_length(p)
    tails = reader.tails(conn, ids + [bench_id], d, n)
    universe_tails = tails[tails["instrument_id"] != bench_id]
    panel = build_panel(universe_tails, ids, _bench_frame(tails, bench_id))
    if len(panel.dates) < 2 or _d(panel.dates[-1]) != d or _d(panel.dates[-2]) != previous:
        raise RunMismatch(f"history around {d} does not line up with the run (expected previous session "
                          f"{previous}); the data changed after the run was made, so re-run the backtest")
    counts = reader.counts(conn, ids, d)
    lengths = universe_tails.groupby("instrument_id").size()
    offsets = np.array([counts.get(i, 0) - int(lengths.get(i, 0)) for i in ids], dtype=np.int64)

    result = compute(panel, p, offsets)
    if executed is not None:
        # Today's P&L depends on what was held after the last two decisions.
        held = result.target.copy()
        for row in (-3, -2):
            if len(panel.dates) >= -row:
                held[row] = executed(_d(panel.dates[row]))
        result = replace(result, pnl=portfolio_pnl(panel, held, p.cost_bps))
    nav_gross_prev, nav_net_prev = store.last_nav(conn, run_id, previous)
    last = np.array([len(panel.dates) - 1])
    store.write_outputs(conn, run_id, result, last,
                        np.array([nav_gross_prev * (1.0 + result.pnl.gross[-1])]),
                        np.array([nav_net_prev * (1.0 + result.pnl.net[-1])]))
    return result


def summary_metrics(result: EngineResult) -> dict:
    pnl, dates = result.pnl, result.panel.dates
    invested = np.flatnonzero(pnl.exposure > 0)
    if len(invested) == 0:
        return {}
    first = invested[0]
    window = slice(first, None)
    d = dates[window]
    return {
        "measured_from": str(d[0]),
        "strategy_gross": summarize(pnl.gross[window], d, pnl.turnover[window]),
        "strategy_net": summarize(pnl.net[window], d, pnl.turnover[window]),
        "buy_and_hold": summarize(pnl.benchmark[window], d),
        "avg_exposure": float(pnl.exposure[window].mean()),
        "avg_names": float(pnl.n_long[window].mean()),
    }


def _refresh_metrics(conn: psycopg.Connection, run_id: UUID, previous: dict) -> None:
    """Recompute the summary from stored daily rows after an advance."""
    daily = store.read_daily(conn, run_id)
    invested = daily.index[daily["n_long"] > 0]
    if len(invested) == 0:
        return
    sub = daily.loc[invested[0]:]
    dates = pd.to_datetime(sub["trade_date"]).to_numpy().astype("datetime64[D]")
    metrics = dict(previous) | {
        "measured_from": str(dates[0]),
        "strategy_gross": summarize(sub["gross"].to_numpy(float), dates, sub["turnover"].to_numpy(float)),
        "strategy_net": summarize(sub["net"].to_numpy(float), dates, sub["turnover"].to_numpy(float)),
        "buy_and_hold": summarize(sub["benchmark"].to_numpy(float), dates),
    }
    conn.execute("UPDATE strategy_run SET metrics = %s WHERE run_id = %s", (Jsonb(metrics), run_id))


def _d(x: np.datetime64) -> date:
    return x.astype("datetime64[D]").item()
