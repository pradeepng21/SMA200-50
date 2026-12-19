"""Corporate-action adjustment.

Convention (back-adjustment, the usual one for signals):
    adjusted(t) = as_traded(t) * F(t),   F(t) = product of price_factor over ex_date > t
so the latest prices are untouched and history is scaled to be comparable with them.

    split_factor    = 1 / ratio                          (1:2 split or 1:1 bonus -> 0.5)
    dividend_factor = 1 - dividend / close the day before the ex-date
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd


def product_after(dates: Iterable[date], events: dict[date, float]) -> np.ndarray:
    """For each date, the product of event values whose date is strictly after it.

    Used both to undo vendor split adjustment (events = split ratios) and to build the
    cumulative adjustment factor (events = price factors).
    """
    days = np.array(list(dates), dtype="datetime64[D]")
    if not events:
        return np.ones(len(days))
    ordered = sorted(events)
    ex = np.array(ordered, dtype="datetime64[D]")
    values = np.array([events[d] for d in ordered], dtype="float64")
    suffix = np.append(np.cumprod(values[::-1])[::-1], 1.0)
    return suffix[np.searchsorted(ex, days, side="right")]


@dataclass(frozen=True)
class ActionRow:
    corporate_action_id: int
    ex_date: date
    action_type: str
    split_ratio: float | None
    cash_amount: float | None


@dataclass(frozen=True)
class Factor:
    ex_date: date
    split_factor: float
    dividend_factor: float
    corporate_action_ids: tuple[int, ...]

    @property
    def price_factor(self) -> float:
        return self.split_factor * self.dividend_factor


@dataclass(frozen=True)
class FactorProblem:
    ex_date: date
    message: str
    observed: dict


def compute_factors(actions: Sequence[ActionRow], valid_closes: pd.Series) -> tuple[list[Factor], list[FactorProblem]]:
    """One factor per ex-date, from actions and the as-traded closes before each ex-date.

    valid_closes: as-traded close indexed by trade_date, sorted, already cleared of
    rows that failed the hard data-quality checks (a zero close must not become the
    denominator of a dividend factor).

    Ex-dates on or before the first close adjust nothing and are skipped.
    """
    factors: list[Factor] = []
    problems: list[FactorProblem] = []
    if valid_closes.empty:
        return factors, problems
    close_dates = np.array(valid_closes.index, dtype="datetime64[D]")
    close_values = valid_closes.to_numpy(dtype="float64")

    by_date: dict[date, list[ActionRow]] = {}
    for a in actions:
        by_date.setdefault(a.ex_date, []).append(a)

    for ex_date in sorted(by_date):
        pos = np.searchsorted(close_dates, np.datetime64(ex_date, "D"), side="left") - 1
        if pos < 0:
            continue
        prev_close = float(close_values[pos])
        day = by_date[ex_date]
        split_factor, dividend_factor, ids = 1.0, 1.0, []
        for a in day:
            if a.action_type in ("split", "bonus") and a.split_ratio:
                split_factor /= a.split_ratio
                ids.append(a.corporate_action_id)
        # A dividend that goes ex on the same day as a split is quoted per post-split
        # share (INFY, 2015-06-15: 1:1 bonus and Rs 14.75), so compare it with the previous
        # close expressed per post-split share.
        prev_close_per_new_share = prev_close * split_factor
        for a in day:
            if a.action_type == "dividend" and a.cash_amount is not None:
                ratio = a.cash_amount / prev_close_per_new_share
                if not 0 < ratio < 0.5:
                    problems.append(FactorProblem(
                        ex_date,
                        f"dividend {a.cash_amount:g} is {ratio:.1%} of the previous close "
                        f"{prev_close_per_new_share:g}; factor not applied",
                        {"cash_amount": a.cash_amount, "prev_close": prev_close_per_new_share},
                    ))
                    continue
                dividend_factor *= 1.0 - ratio
                ids.append(a.corporate_action_id)
        if ids:
            factors.append(Factor(ex_date, split_factor, dividend_factor, tuple(ids)))
    return factors, problems


def cumulative_factor(dates: Iterable[date], factors: Sequence[Factor]) -> np.ndarray:
    return product_after(dates, {f.ex_date: f.price_factor for f in factors})
