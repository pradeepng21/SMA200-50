"""Undoing vendor split adjustment, and building adjustment factors, checked by hand."""

from datetime import date

import numpy as np
import pandas as pd
import pytest

from trendpipe.etl.adjust import ActionRow, compute_factors, cumulative_factor, product_after
from trendpipe.etl.normalize import as_traded
from trendpipe.etl.sources import BAR_COLUMNS, RawResponse


def test_product_after_counts_only_strictly_later_events():
    events = {date(2024, 1, 10): 2.0, date(2024, 1, 20): 5.0}
    days = [date(2024, 1, 9), date(2024, 1, 10), date(2024, 1, 15), date(2024, 1, 20), date(2024, 1, 21)]
    assert product_after(days, events).tolist() == [10.0, 5.0, 5.0, 1.0, 1.0]
    assert product_after(days, {}).tolist() == [1.0] * 5


def _response(rows, splits=None, dividends=None):
    return RawResponse(bars=pd.DataFrame(rows, columns=BAR_COLUMNS), splits=splits or {}, dividends=dividends or {})


def test_reliance_style_double_bonus_is_undone():
    # Yahoo shows 2017-09-06 at ~375 because two 1:1 bonuses followed. It traded at ~1,500.
    resp = _response(
        [
            (date(2017, 9, 6), 371.77, 377.73, 370.0, 375.0, 374.0, 48_745_984.0),
            (date(2017, 9, 7), 376.25, 380.59, 374.0, 378.0, 377.0, 16_205_339.0),   # first bonus ex-date
            (date(2024, 10, 28), 1340.0, 1350.0, 1330.0, 1345.0, 1345.0, 9_000_000.0),  # second bonus ex-date
        ],
        splits={date(2017, 9, 7): 2.0, date(2024, 10, 28): 2.0},
        dividends={date(2017, 9, 6): 3.25},
    )
    bars, actions = as_traded(resp, date(2017, 1, 1), date(2024, 12, 31))
    assert bars["split_multiplier"].tolist() == [4.0, 2.0, 1.0]
    assert bars["close"].tolist() == [1500.0, 756.0, 1345.0]
    assert bars["vendor_close"].tolist() == [375.0, 378.0, 1345.0]
    assert bars["volume"].tolist() == [12_186_496, 8_102_670, 9_000_000]   # volumes were multiplied, so divide
    dividend = next(a for a in actions if a.action_type == "dividend")
    assert (dividend.vendor_amount, dividend.cash_amount) == (3.25, 13.0)  # 13 per share actually paid
    assert {(a.ex_date, a.split_ratio) for a in actions if a.action_type == "split"} == {
        (date(2017, 9, 7), 2.0), (date(2024, 10, 28), 2.0)}


def test_rows_outside_the_window_are_dropped_but_their_splits_still_count():
    # Today's bar is not final, so it is outside the window, but the split on it has
    # already been applied by the vendor to yesterday's price.
    resp = _response(
        [(date(2024, 5, 9), 500.0, 505.0, 495.0, 500.0, 500.0, 1000.0),
         (date(2024, 5, 10), 1002.0, 1010.0, 990.0, 1001.0, 1001.0, 500.0)],
        splits={date(2024, 5, 10): 0.5},   # a 2:1 consolidation
    )
    bars, actions = as_traded(resp, date(2024, 5, 1), date(2024, 5, 9))
    assert bars["trade_date"].tolist() == [date(2024, 5, 9)]
    assert bars["close"].iat[0] == 250.0
    assert [a.ex_date for a in actions] == [date(2024, 5, 10)]


def test_missing_volume_stays_missing():
    resp = _response([(date(2024, 5, 9), 1.0, 1.0, 1.0, 1.0, np.nan, np.nan)])
    bars, _ = as_traded(resp, date(2024, 5, 1), date(2024, 5, 31))
    assert bars["volume"].isna().all()


def _closes(pairs):
    return pd.Series([p for _, p in pairs], index=[d for d, _ in pairs], dtype="float64")


def test_split_and_dividend_factors():
    closes = _closes([(date(2024, 1, 1), 200.0), (date(2024, 1, 2), 100.0), (date(2024, 1, 3), 98.0)])
    actions = [
        ActionRow(1, date(2024, 1, 2), "split", 2.0, None),
        ActionRow(2, date(2024, 1, 3), "dividend", None, 2.0),
    ]
    factors, problems = compute_factors(actions, closes)
    assert problems == []
    assert [(f.ex_date, f.split_factor, f.dividend_factor) for f in factors] == [
        (date(2024, 1, 2), 0.5, 1.0), (date(2024, 1, 3), 1.0, 0.98)]
    cum = cumulative_factor(closes.index, factors)
    assert cum == pytest.approx([0.49, 0.98, 1.0])
    adjusted = closes.to_numpy() * cum
    assert adjusted == pytest.approx([98.0, 98.0, 98.0])  # no fake returns from the split or the payout


def test_dividend_on_a_split_day_is_per_post_split_share():
    # INFY 2015-06-15: 1:1 bonus, and Rs 14.75 per post-bonus share (Rs 29.50 per old share).
    closes = _closes([(date(2015, 6, 12), 1975.05), (date(2015, 6, 15), 990.45)])
    actions = [ActionRow(1, date(2015, 6, 15), "split", 2.0, None),
               ActionRow(2, date(2015, 6, 15), "dividend", None, 14.75)]
    (factor,), _ = compute_factors(actions, closes)
    assert factor.dividend_factor == pytest.approx(1 - 29.50 / 1975.05)
    assert factor.split_factor == 0.5


def test_actions_before_the_first_bar_adjust_nothing():
    closes = _closes([(date(2024, 1, 5), 100.0)])
    factors, _ = compute_factors([ActionRow(1, date(2024, 1, 5), "dividend", None, 1.0)], closes)
    assert factors == []


def test_absurd_dividend_is_reported_not_applied():
    closes = _closes([(date(2024, 1, 1), 100.0), (date(2024, 1, 2), 100.0)])
    factors, problems = compute_factors([ActionRow(7, date(2024, 1, 2), "dividend", None, 150.0)], closes)
    assert factors == []
    assert "150.0%" in problems[0].message
