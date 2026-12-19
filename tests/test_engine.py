"""The engine's pure functions: hand-checked values, no look-ahead, and the guarantee
that one incremental step reproduces the batch row exactly."""

import math
import statistics
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from trendpipe.config import StrategyParams
from trendpipe.engine.core import (Panel, build_panel, compute, instrument_features, portfolio_pnl,
                                   target_weights, window_length)

SPEC = StrategyParams(name="spec", sma_fast=50, sma_slow=200, min_bars=200, vol_window=20,
                      max_weight=0.10, cost_bps=10.0)
TINY = StrategyParams(name="tiny", sma_fast=2, sma_slow=3, min_bars=3, vol_window=2, max_weight=0.5, cost_bps=10.0)


# ---------------------------------------------------------------- indicators, by hand

def test_indicators_on_a_four_bar_series():
    f = instrument_features(np.array([10.0, 11.0, 12.0, 13.0]), TINY)
    assert f.n_bars.tolist() == [1, 2, 3, 4]
    assert f.sma_fast[1:].tolist() == [10.5, 11.5, 12.5]
    assert np.isnan(f.sma_slow[:2]).all() and f.sma_slow[2:].tolist() == [11.0, 12.0]
    assert np.isnan(f.vol[:2]).all()        # 2 returns need 3 bars
    assert f.vol[2] == pytest.approx(statistics.stdev([math.log(11 / 10), math.log(12 / 11)]), rel=1e-12)
    assert f.vol[3] == pytest.approx(statistics.stdev([math.log(12 / 11), math.log(13 / 12)]), rel=1e-12)


def test_spec_windows_on_a_linear_series():
    close = np.arange(1.0, 251.0)          # 1, 2, ..., 250
    f = instrument_features(close, SPEC)
    assert f.sma_fast[-1] == 225.5          # mean(201..250)
    assert f.sma_slow[-1] == 150.5          # mean(51..250)
    assert np.isnan(f.sma_slow[198]) and f.sma_slow[199] == 100.5   # first defined at the 200th bar
    expected_vol = statistics.stdev([math.log((k + 1) / k) for k in range(230, 250)])
    assert f.vol[-1] == pytest.approx(expected_vol, rel=1e-12)


def test_a_stock_needs_200_bars_before_it_can_be_long():
    panel = _panel_from_closes({1: np.arange(100.0, 301.0)})     # 201 rising bars
    r = compute(panel, SPEC)
    assert not r.signal[198, 0]       # 199 bars: no slow SMA yet
    assert r.signal[199, 0]           # 200 bars and fast > slow


def test_inverse_vol_weights_with_cap_and_cash():
    # The worked example: sigma 1%, 1.25%, 2%, 2.5%, 4% -> 33.9/27.1/17.0/13.6/8.5% before the cap.
    vol = np.array([0.01, 0.0125, 0.02, 0.025, 0.04, 0.01])
    signal = np.array([True, True, True, True, True, False])
    raw, w = target_weights(signal, vol, 0.10)
    assert raw == pytest.approx([100 / 295, 80 / 295, 50 / 295, 40 / 295, 25 / 295, 0.0])
    assert w == pytest.approx([0.10, 0.10, 0.10, 0.10, 25 / 295, 0.0])
    assert 1 - w.sum() == pytest.approx(0.5153, abs=1e-4)       # cash, not redistributed


def test_no_longs_means_all_cash():
    raw, w = target_weights(np.array([False, False]), np.array([0.01, 0.02]), 0.10)
    assert raw.tolist() == [0.0, 0.0] and w.tolist() == [0.0, 0.0]


# ---------------------------------------------------------------- P&L, by hand

def _panel(opens, closes, bench=None) -> Panel:
    o, c = np.atleast_2d(np.array(opens, float)), np.atleast_2d(np.array(closes, float))
    if o.shape[0] == 1:
        o, c = o.T, c.T
    T, N = c.shape
    dates = np.array([np.datetime64("2024-01-01") + i for i in range(T)])
    return Panel(dates, np.arange(1, N + 1), np.ascontiguousarray(o), np.ascontiguousarray(c),
                 np.array(bench if bench is not None else [np.nan] * T, float))


def test_trade_at_next_open_and_charge_costs():
    panel = _panel([100, 102, 103], [101, 104, 102])
    targets = np.array([[1.0], [1.0], [0.0]])          # long decided at close 0 and close 1
    pnl = portfolio_pnl(panel, targets, cost_bps=10)
    assert pnl.gross[0] == 0 and pnl.turnover[0] == 0             # nothing held on day 0
    assert pnl.gross[1] == pytest.approx(104 / 102 - 1)           # bought at the open of day 1, not the close of day 0
    assert pnl.turnover[1] == pytest.approx(1.0)
    assert pnl.net[1] == pytest.approx((1 - 0.001) * 104 / 102 - 1)
    assert pnl.gross[2] == pytest.approx(102 / 104 - 1)           # overnight then intraday = close to close
    assert pnl.turnover[2] == pytest.approx(0.0)                  # still fully invested: nothing to trade


def test_drift_is_traded_back_to_target():
    panel = _panel([[100, 100], [100, 100], [110, 100], [110, 100]],
                   [[100, 100], [110, 100], [110, 100], [110, 100]])
    targets = np.full((4, 2), 0.5)
    pnl = portfolio_pnl(panel, targets, cost_bps=10)
    # Day 1: A +10%, B flat, so holdings drift to 0.55/1.05 and 0.50/1.05. Day 2 trades them back.
    assert pnl.gross[1] == pytest.approx(0.05)
    assert pnl.turnover[2] == pytest.approx(2 * (0.55 / 1.05 - 0.5))


# ---------------------------------------------------------------- no look-ahead

def _random_panel(T=320, N=6, seed=3, gaps=True) -> Panel:
    rng = np.random.default_rng(seed)
    drift = rng.normal(0.0005, 0.001, N)
    close = 100 * np.exp(np.cumsum(rng.normal(drift, 0.015, (T, N)), axis=0))
    open_ = close * np.exp(rng.normal(0, 0.004, (T, N)))
    if gaps:
        mask = rng.random((T, N)) < 0.02
        mask[:, 0] = False
        close[mask] = np.nan
        open_[mask] = np.nan
        close[:40, 5] = np.nan              # a late listing
        open_[:40, 5] = np.nan
    bench = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.01, T)))
    dates = np.array([np.datetime64("2020-01-01") + i for i in range(T)])
    return Panel(dates, np.arange(1, N + 1), np.ascontiguousarray(open_), np.ascontiguousarray(close), bench)


def _rows(r, k):
    """Everything compute() produced, for rows 0..k."""
    f, p = r.features, r.pnl
    return [f.n_bars[: k + 1], f.sma_fast[: k + 1], f.sma_slow[: k + 1], f.vol[: k + 1], r.signal[: k + 1],
            r.raw_weight[: k + 1], r.target[: k + 1], p.gross[: k + 1], p.net[: k + 1], p.cost[: k + 1],
            p.turnover[: k + 1], p.exposure[: k + 1], p.n_long[: k + 1], p.benchmark[: k + 1]]


def _same(a, b):
    return all(np.array_equal(x, y, equal_nan=True) for x, y in zip(a, b))


def test_changing_data_after_t_changes_nothing_up_to_t():
    panel = _random_panel()
    k = 260
    base = compute(panel, SPEC)
    rng = np.random.default_rng(99)
    shock = np.exp(rng.normal(0, 0.3, panel.adj_close[k + 1:].shape))
    future = replace(panel,
                     adj_open=np.ascontiguousarray(np.vstack([panel.adj_open[: k + 1], panel.adj_open[k + 1:] * shock])),
                     adj_close=np.ascontiguousarray(np.vstack([panel.adj_close[: k + 1], panel.adj_close[k + 1:] * shock])),
                     bench_close=np.concatenate([panel.bench_close[: k + 1], panel.bench_close[k + 1:] * 3]))
    assert _same(_rows(base, k), _rows(compute(future, SPEC), k))

    truncated = replace(panel, dates=panel.dates[: k + 1], adj_open=np.ascontiguousarray(panel.adj_open[: k + 1]),
                        adj_close=np.ascontiguousarray(panel.adj_close[: k + 1]),
                        bench_close=panel.bench_close[: k + 1])
    assert _same(_rows(base, k), _rows(compute(truncated, SPEC), k))


def test_back_adjustment_for_a_later_dividend_does_not_change_decisions():
    # A dividend after t rescales every adjusted price up to t by the same factor. Decisions
    # use ratios (SMA vs SMA, log returns), so they must not move.
    panel = _random_panel(gaps=False)
    k = 280
    scaled_close, scaled_open = panel.adj_close.copy(), panel.adj_open.copy()
    scaled_close[: k + 1, 2] *= 0.97
    scaled_open[: k + 1, 2] *= 0.97
    a = compute(panel, SPEC)
    b = compute(replace(panel, adj_close=scaled_close, adj_open=scaled_open), SPEC)
    assert np.array_equal(a.signal[: k + 1], b.signal[: k + 1])
    assert np.allclose(a.target[: k + 1], b.target[: k + 1], rtol=1e-12, atol=0)


# ---------------------------------------------------------------- incremental == batch, exactly

def _to_long(panel: Panel) -> tuple[pd.DataFrame, pd.DataFrame]:
    T, N = panel.adj_close.shape
    rows = [(int(panel.instrument_ids[j]), panel.dates[t].item(), panel.adj_open[t, j], panel.adj_close[t, j])
            for j in range(N) for t in range(T) if not np.isnan(panel.adj_close[t, j])]
    bars = pd.DataFrame(rows, columns=["instrument_id", "trade_date", "adj_open", "adj_close"])
    bench = pd.DataFrame({"trade_date": [d.item() for d in panel.dates], "adj_close": panel.bench_close})
    return bars, bench


def _tail_panel(bars, bench, ids, t_date, n):
    """What the incremental step reads: the last n bars per instrument up to t."""
    upto = bars[bars["trade_date"] <= t_date]
    tails = upto.groupby("instrument_id", group_keys=False).tail(n)
    bench_tail = bench[bench["trade_date"] <= t_date].tail(n)
    counts = upto.groupby("instrument_id").size()
    lengths = tails.groupby("instrument_id").size()
    offsets = np.array([int(counts.get(i, 0)) - int(lengths.get(i, 0)) for i in ids], dtype=np.int64)
    return build_panel(tails, ids, bench_tail), offsets


def test_one_incremental_step_reproduces_the_batch_row_bit_for_bit():
    panel = _random_panel(T=300)
    bars, bench = _to_long(panel)
    ids = panel.instrument_ids.tolist()
    full = build_panel(bars, ids, bench)
    batch = compute(full, SPEC)
    n = window_length(SPEC)
    for t in range(len(full.dates) - 40, len(full.dates)):
        tail_panel, offsets = _tail_panel(bars, bench, ids, full.dates[t].item(), n)
        inc = compute(tail_panel, SPEC, offsets)
        assert tail_panel.dates[-1] == full.dates[t]
        got = [x[-1] for x in _rows(inc, len(tail_panel.dates) - 1)]
        want = [x[t] for x in _rows(batch, t)]
        for name, g, w in zip(["n_bars", "sma_fast", "sma_slow", "vol", "signal", "raw", "target", "gross", "net",
                               "cost", "turnover", "exposure", "n_long", "benchmark"], got, want):
            assert np.array_equal(g, w, equal_nan=True), f"{name} differs at row {t}"


def _panel_from_closes(series: dict[int, np.ndarray]) -> Panel:
    T = max(len(s) for s in series.values())
    ids = sorted(series)
    close = np.full((T, len(ids)), np.nan)
    for j, i in enumerate(ids):
        close[: len(series[i]), j] = series[i]
    dates = np.array([np.datetime64("2020-01-01") + k for k in range(T)])
    return Panel(dates, np.array(ids), close.copy(), close, np.full(T, np.nan))
