"""Summary statistics for the sanity check against buy-and-hold.

Conventions: 252 sessions a year, risk-free rate 0, Sharpe from daily returns, CAGR on
calendar time. Turnover is one-way and annualised: mean(sum |trade|) / 2 * 252. Every
series is measured over the same period: from the strategy's first position to the end.
"""

from __future__ import annotations

import math

import numpy as np

PERIODS_PER_YEAR = 252


def summarize(returns: np.ndarray, dates: np.ndarray, turnover: np.ndarray | None = None) -> dict:
    r = np.nan_to_num(np.asarray(returns, dtype="float64"), nan=0.0)
    nav = np.cumprod(1.0 + r)
    days = (dates[-1] - dates[0]).astype("timedelta64[D]").astype(int)
    years = days / 365.25 if days > 0 else float("nan")
    sd = r.std(ddof=1) if len(r) > 1 else float("nan")
    out = {
        "start": str(dates[0]),
        "end": str(dates[-1]),
        "total_return": float(nav[-1] - 1.0),
        "cagr": float(nav[-1] ** (1.0 / years) - 1.0) if years and years > 0 else None,
        "volatility": float(sd * math.sqrt(PERIODS_PER_YEAR)),
        "sharpe": float(r.mean() / sd * math.sqrt(PERIODS_PER_YEAR)) if sd > 0 else None,
        "max_drawdown": float((nav / np.maximum.accumulate(nav) - 1.0).min()),
    }
    if turnover is not None:
        out["turnover_annual"] = float(np.mean(turnover) / 2.0 * PERIODS_PER_YEAR)
    return out


def format_table(rows: dict[str, dict]) -> str:
    cols = [("cagr", "CAGR", "{:+.2%}"), ("volatility", "Vol", "{:.2%}"), ("sharpe", "Sharpe", "{:.2f}"),
            ("max_drawdown", "MaxDD", "{:.2%}"), ("turnover_annual", "Turnover/yr", "{:.2f}x")]
    head = f"{'':22s}" + "".join(f"{label:>13s}" for _, label, _ in cols)
    lines = [head]
    for name, stats in rows.items():
        cells = []
        for key, _, fmt in cols:
            v = stats.get(key)
            cells.append(f"{fmt.format(v) if v is not None else '-':>13s}")
        lines.append(f"{name:22s}" + "".join(cells))
    return "\n".join(lines)
