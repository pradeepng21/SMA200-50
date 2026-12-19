"""The strategy, as pure functions over a price panel. No database, no clock.

One property makes batch and incremental the same code path: every output for day t
depends only on a bounded trailing window of inputs.

    signal, weight at t   the instrument's last `sma_slow` valid bars up to t
    P&L on day t          targets at t-1 and t-2, prices at t-1 and t

`compute()` evaluates every row of whatever panel it is given. Batch passes the full
history. Incremental passes the trailing window (the last sma_slow + 3 bars per
instrument) and keeps the last row. Rolling statistics are computed window by window
(each window summed on its own), never as running sums, so the same window always gives
the same bits, wherever it sits in the panel. tests/test_engine.py checks this exactly.

Conventions (the spec leaves these open; they are documented in docs/engine.md):
  * Moving averages and sigma use the last N *valid* bars. Missing days are skipped,
    never filled.
  * sigma is the sample standard deviation (ddof=1) of the last `vol_window` daily log
    returns of adjusted close.
  * A stock with no bar on a panel date keeps its last features (as-of) and its last
    price for valuation: no move until its next bar.
  * Targets decided at close t are traded at the open of the next panel date. The book
    is marked at each close, so a day has an overnight leg on the old holdings and an
    intraday leg on the new targets. Costs are charged on |target - drifted holding| at
    the open. Cash earns nothing.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

from trendpipe.config import StrategyParams


@dataclass(frozen=True)
class Panel:
    """Prices on a common date axis. Rows are dates, columns are instruments; NaN means no bar.

    The date axis is the union of the universe's bar dates. The benchmark is aligned to
    it as-of, and never adds dates of its own.
    """

    dates: np.ndarray            # datetime64[D], ascending, length T
    instrument_ids: np.ndarray   # int64, length N, fixed order
    adj_open: np.ndarray         # float64 [T, N], C-contiguous
    adj_close: np.ndarray        # float64 [T, N]
    bench_close: np.ndarray      # float64 [T], as-of aligned, NaN before the first bar

    @property
    def has_bar(self) -> np.ndarray:
        return ~np.isnan(self.adj_close)


def build_panel(bars: pd.DataFrame, instrument_ids: Sequence[int], bench: pd.DataFrame | None = None) -> Panel:
    """bars: long rows (instrument_id, trade_date, adj_open, adj_close) for the universe.
    bench: long rows (trade_date, adj_close) for the benchmark."""
    ids = np.asarray(instrument_ids, dtype=np.int64)
    if bars.empty:
        empty = np.empty((0, len(ids)))
        return Panel(np.array([], dtype="datetime64[D]"), ids, empty, empty.copy(), np.array([]))
    dates = pd.DatetimeIndex(np.sort(pd.to_datetime(bars["trade_date"]).unique()))

    def wide(col: str) -> np.ndarray:
        p = bars.pivot(index="trade_date", columns="instrument_id", values=col)
        p.index = pd.to_datetime(p.index)
        return np.ascontiguousarray(p.reindex(index=dates, columns=ids).to_numpy(dtype="float64"))

    bench_close = np.full(len(dates), np.nan)
    if bench is not None and not bench.empty:
        b = bench.set_index(pd.to_datetime(bench["trade_date"]))["adj_close"].astype("float64").sort_index()
        bench_close = b.reindex(b.index.union(dates)).ffill().reindex(dates).to_numpy()
    return Panel(dates.to_numpy().astype("datetime64[D]"), ids, wide("adj_open"), wide("adj_close"), bench_close)


# ---------------------------------------------------------------- indicators

def _rolling_mean(x: np.ndarray, window: int) -> np.ndarray:
    out = np.full(len(x), np.nan)
    if len(x) >= window:
        out[window - 1:] = sliding_window_view(x, window).mean(axis=-1)
    return out


def _rolling_std(x: np.ndarray, window: int) -> np.ndarray:
    out = np.full(len(x), np.nan)
    if len(x) >= window:
        out[window - 1:] = sliding_window_view(x, window).std(axis=-1, ddof=1)
    return out


@dataclass(frozen=True)
class Features:
    n_bars: np.ndarray    # valid bars up to and including each bar
    sma_fast: np.ndarray
    sma_slow: np.ndarray
    vol: np.ndarray       # sigma of the last vol_window daily log returns


def instrument_features(adj_close: np.ndarray, p: StrategyParams, offset: int = 0) -> Features:
    """Features at each of one instrument's valid bars.

    adj_close: the instrument's valid adjusted closes, oldest first (no gaps or NaN).
    offset: valid bars that precede this array (non-zero only for a trailing window).
    """
    close = np.ascontiguousarray(adj_close, dtype="float64")
    n = len(close)
    log_ret = np.empty(n)
    log_ret[0] = np.nan
    log_ret[1:] = np.diff(np.log(close))
    vol = np.full(n, np.nan)
    if n > p.vol_window:
        vol[p.vol_window:] = _rolling_std(log_ret[1:], p.vol_window)[p.vol_window - 1:]
    return Features(
        n_bars=offset + np.arange(1, n + 1, dtype="float64"),
        sma_fast=_rolling_mean(close, p.sma_fast),
        sma_slow=_rolling_mean(close, p.sma_slow),
        vol=vol,
    )


def _ffill(a: np.ndarray) -> np.ndarray:
    return np.ascontiguousarray(pd.DataFrame(a).ffill().to_numpy())


def panel_features(panel: Panel, p: StrategyParams, offsets: np.ndarray | None = None) -> Features:
    """Features for every (date, instrument), as-of: a date without a bar keeps the
    instrument's last values. NaN before its first bar."""
    T, N = panel.adj_close.shape
    offsets = np.zeros(N, dtype=np.int64) if offsets is None else offsets
    out = {k: np.full((T, N), np.nan) for k in ("n_bars", "sma_fast", "sma_slow", "vol")}
    has = panel.has_bar
    for j in range(N):
        rows = np.flatnonzero(has[:, j])
        if len(rows) == 0:
            continue
        f = instrument_features(panel.adj_close[rows, j], p, int(offsets[j]))
        for k in out:
            out[k][rows, j] = getattr(f, k)
    return Features(**{k: _ffill(v) for k, v in out.items()})


# ---------------------------------------------------------------- signals and sizing

def signals(f: Features, p: StrategyParams) -> np.ndarray:
    """Long when SMA fast > SMA slow and there are at least min_bars valid bars."""
    with np.errstate(invalid="ignore"):
        return (f.n_bars >= p.min_bars) & (f.sma_fast > f.sma_slow)


def target_weights(signal: np.ndarray, vol: np.ndarray, max_weight: float) -> tuple[np.ndarray, np.ndarray]:
    """Weights proportional to 1/sigma over the longs, scaled to 100% gross, then each
    capped at max_weight with the excess left in cash. Works on [N] or [T, N].

    Returns (raw, capped). A long with no usable sigma gets weight 0.
    """
    with np.errstate(invalid="ignore", divide="ignore"):
        usable = signal & np.isfinite(vol) & (vol > 0)
        inv = np.where(usable, 1.0 / np.where(usable, vol, 1.0), 0.0)
        total = inv.sum(axis=-1, keepdims=True)
        raw = np.divide(inv, total, out=np.zeros_like(inv), where=total > 0)
    return raw, np.minimum(raw, max_weight)


# ---------------------------------------------------------------- portfolio

@dataclass(frozen=True)
class DailyPnL:
    gross: np.ndarray        # [T] return of the book from close t-1 to close t, before costs
    net: np.ndarray          # after costs
    cost: np.ndarray         # cost as a fraction of NAV at close t-1
    turnover: np.ndarray     # sum |target - drifted holding| traded at the open of t
    exposure: np.ndarray     # gross weight held during t (cash = 1 - exposure)
    n_long: np.ndarray
    benchmark: np.ndarray    # benchmark close-to-close return


def portfolio_pnl(panel: Panel, targets: np.ndarray, cost_bps: float) -> DailyPnL:
    """Mark-to-market P&L with execution at the next open.

    targets[t] is decided at close t and traded at the open of t+1:
        overnight  close t-1 -> open t   on holdings h[t-1] (yesterday's trade, drifted)
        trade      at open t             to targets[t-1]; cost = kappa * sum|w - p|
        intraday   open t -> close t     on targets[t-1]
    """
    C = _ffill(panel.adj_close)
    has = panel.has_bar
    O = np.where(has, panel.adj_open, C)                      # no bar: no move, trade at last price
    prev_c = np.vstack([np.full((1, C.shape[1]), np.nan), C[:-1]])
    with np.errstate(invalid="ignore", divide="ignore"):
        r_on = np.nan_to_num(O / prev_c - 1.0, nan=0.0)
        r_id = np.nan_to_num(C / O - 1.0, nan=0.0)

    zeros = np.zeros((1, targets.shape[1]))
    w = np.vstack([zeros, targets[:-1]])                     # held during t = decided at t-1
    R_id = (w * r_id).sum(axis=1)
    h = w * (1.0 + r_id) / (1.0 + R_id)[:, None]             # holdings at close t
    h_prev = np.vstack([zeros, h[:-1]])
    R_on = (h_prev * r_on).sum(axis=1)
    pre_trade = h_prev * (1.0 + r_on) / (1.0 + R_on)[:, None]
    turnover = np.abs(w - pre_trade).sum(axis=1)

    kappa = cost_bps / 10_000.0
    gross = (1.0 + R_on) * (1.0 + R_id) - 1.0
    net = (1.0 + R_on) * (1.0 - kappa * turnover) * (1.0 + R_id) - 1.0
    cost = kappa * turnover * (1.0 + R_on)

    b = panel.bench_close
    bench = np.full(len(b), np.nan)
    if len(b) > 1:
        bench[1:] = b[1:] / b[:-1] - 1.0
    return DailyPnL(gross, net, cost, turnover, w.sum(axis=1), (w > 0).sum(axis=1), bench)


# ---------------------------------------------------------------- everything

@dataclass(frozen=True)
class EngineResult:
    panel: Panel
    features: Features
    signal: np.ndarray       # bool [T, N]
    raw_weight: np.ndarray   # [T, N]
    target: np.ndarray       # [T, N], decided at close t
    pnl: DailyPnL


def compute(panel: Panel, p: StrategyParams, offsets: np.ndarray | None = None) -> EngineResult:
    """The whole strategy on whatever panel it is given: full history (batch) or a
    trailing window (incremental). Only rows with a complete window are meaningful;
    for the full history that is every row."""
    f = panel_features(panel, p, offsets)
    sig = signals(f, p)
    raw, target = target_weights(sig, f.vol, p.max_weight)
    return EngineResult(panel, f, sig, raw, target, portfolio_pnl(panel, target, p.cost_bps))


def window_length(p: StrategyParams) -> int:
    """Valid bars per instrument that an incremental step needs. sma_slow covers the
    features at t; +2 covers the targets at t-1 and t-2 that today's P&L depends on;
    +1 provides the close before the oldest of those for the overnight return."""
    return max(p.sma_slow, p.vol_window + 1) + 3
