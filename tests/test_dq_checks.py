"""Each data-quality check on small hand-built histories."""

from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from trendpipe.config import DQConfig
from trendpipe.etl.adjust import ActionRow
from trendpipe.etl.calendar import Calendar
from trendpipe.etl.dq import dedupe, evaluate, restatements, split_empty

CFG = DQConfig(extreme_return=0.20, spike_return=0.25, stale_run=5, vendor_mismatch=0.005)


def weekdays(start: date, n: int) -> list[date]:
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


SESSIONS = weekdays(date(2024, 1, 1), 30)
CAL = Calendar(regular=frozenset(SESSIONS), trading=frozenset(SESSIONS), first=SESSIONS[0], last=SESSIONS[-1])


def history(closes, dates=None, run_ids=None, vendor_adj=None) -> pd.DataFrame:
    """Bars around each close with a 1% range, volume 1000."""
    dates = dates or SESSIONS[: len(closes)]
    c = np.array(closes, dtype="float64")
    return pd.DataFrame({
        "trade_date": dates, "open": c, "high": c * 1.01, "low": c * 0.99, "close": c,
        "volume": pd.array([1000] * len(c), dtype="Int64"),
        "vendor_adj_close": c if vendor_adj is None else np.array(vendor_adj, dtype="float64"),
        "ingestion_run_id": run_ids or [1] * len(c),
    })


def run(raw, actions=(), evaluate_from=None, eval_end=None):
    return evaluate(raw, list(actions), CAL, evaluate_from=evaluate_from or raw["trade_date"].iat[0],
                    eval_end=eval_end or raw["trade_date"].iat[-1], cfg=CFG)


def found(ev, check=None):
    return {(i.check, i.trade_date, i.severity) for i in ev.issues if check is None or i.check == check}


def test_clean_history_raises_nothing():
    ev = run(history([100, 101, 100.5, 102, 101.7, 103]))
    assert ev.issues == []
    assert ev.checked["ohlc_consistency"] == 6


def test_missing_and_non_positive_prices_are_quarantined():
    raw = history([100, 101, 102, 103])
    raw.loc[1, "close"] = np.nan
    raw.loc[2, ["open", "low", "close"]] = [0.0, 0.0, 0.0]
    ev = run(raw)
    assert found(ev) >= {("missing_value", SESSIONS[1], "error"), ("non_positive_price", SESSIONS[2], "error")}
    assert all(i.quarantined for i in ev.issues if i.check in ("missing_value", "non_positive_price"))


@pytest.mark.parametrize("field, value", [("low", 100.5), ("high", 99.5), ("open", 102.0)])
def test_ohlc_that_does_not_bracket_open_and_close_is_quarantined(field, value):
    raw = history([100, 100, 100])
    raw.loc[1, field] = value
    assert found(run(raw), "ohlc_consistency") == {("ohlc_consistency", SESSIONS[1], "error")}


def test_bar_on_a_closed_day_is_quarantined():
    saturday = date(2024, 1, 6)
    raw = history([100, 101, 102], dates=[SESSIONS[3], SESSIONS[4], saturday])
    assert found(run(raw)) == {("off_calendar", saturday, "error")}


def test_vendor_filled_bar_is_quarantined():
    # 15 Jan 2026: an NSE holiday on which Yahoo served O=H=L=C=previous close, volume 0.
    raw = history([1458.8, 1458.8, 1457.9])
    raw.loc[1, ["open", "high", "low"]] = 1458.8
    raw.loc[1, "volume"] = 0
    assert found(run(raw), "stale_bar") == {("stale_bar", SESSIONS[1], "error")}


def test_isolated_spike_is_quarantined_and_its_neighbour_is_not_blamed():
    ev = run(history([100, 101, 150, 101.5, 102]))
    assert found(ev, "price_spike") == {("price_spike", SESSIONS[2], "error")}
    assert found(ev, "extreme_return") == set()   # 101 -> 101.5 once the spike is set aside


def test_short_run_of_bad_bars_is_quarantined():
    # NIFTYBEES, Dec 2019: Yahoo shows two sessions at a tenth of the real price.
    ev = run(history([129.25, 130.0, 13.02, 13.03, 129.93, 129.45]))
    assert found(ev) == {("price_spike", SESSIONS[2], "error"), ("price_spike", SESSIONS[3], "error")}


def test_real_crash_that_does_not_reverse_is_reported_not_quarantined():
    ev = run(history([100, 101, 70, 69, 71]))
    assert found(ev) == {("extreme_return", SESSIONS[2], "warn")}


def test_split_day_is_not_an_extreme_return():
    raw = history([200, 202, 101, 102])   # 1:2 split effective on the third session
    split = [ActionRow(1, SESSIONS[2], "split", 2.0, None)]
    assert found(run(raw, split), "extreme_return") == set()
    assert found(run(raw), "extreme_return") == {("extreme_return", SESSIONS[2], "warn")}


def test_unchanged_close_run_is_reported():
    ev = run(history([100, 100, 100, 100, 100, 100, 101]))
    assert found(ev, "stale_run") == {("stale_run", SESSIONS[4], "warn"), ("stale_run", SESSIONS[5], "warn")}


def test_vendor_mismatch_only_within_one_download():
    closes = [100, 101, 102, 103]
    vendor = [100, 101, 80, 81]   # vendor thinks something happened on day 3
    same_run = run(history(closes, vendor_adj=vendor))
    assert found(same_run, "vendor_mismatch") == {("vendor_mismatch", SESSIONS[2], "warn")}
    split_runs = run(history(closes, vendor_adj=vendor, run_ids=[1, 1, 2, 2]))
    assert found(split_runs, "vendor_mismatch") == set()   # different downloads are not comparable


def test_missing_session_is_a_gap_not_a_quarantine():
    dates = [SESSIONS[0], SESSIONS[1], SESSIONS[3]]
    ev = run(history([100, 101, 102], dates=dates))
    assert found(ev) == {("calendar_gap", SESSIONS[2], "warn")}
    assert ev.checked["calendar_gap"] == 4


def test_rows_before_the_scope_give_context_but_are_not_re_reported():
    raw = history([100, 0.0, 101, 102, 140])
    raw.loc[1, ["open", "high", "low", "close"]] = 0.0
    ev = run(raw, evaluate_from=SESSIONS[3])
    assert found(ev) == {("extreme_return", SESSIONS[4], "warn")}
    assert ev.checked["non_positive_price"] == 2


def test_rows_without_any_price_are_set_aside_and_reported():
    bars = history([100, 101, 102]).drop(columns=["vendor_adj_close", "ingestion_run_id"])
    bars.loc[2, ["open", "high", "low", "close"]] = np.nan
    bars.loc[1, "open"] = np.nan                       # partly missing: stored, then quarantined
    kept, issues = split_empty(bars)
    assert kept["trade_date"].tolist() == SESSIONS[:2]
    assert [(i.check, i.trade_date, i.severity) for i in issues] == [("empty_bar", SESSIONS[2], "warn")]


def test_dedupe_keeps_one_row_and_tells_identical_from_conflicting():
    bars = history([100, 101, 102]).drop(columns=["vendor_adj_close", "ingestion_run_id"])
    twin = bars.iloc[[1]]
    clash = bars.iloc[[2]].assign(close=999.0)
    out, issues = dedupe(pd.concat([bars, twin, clash], ignore_index=True))
    assert out["trade_date"].tolist() == SESSIONS[:3]
    assert out["close"].tolist() == [100.0, 101.0, 102.0]          # first version kept
    assert {(i.trade_date, i.severity) for i in issues} == {(SESSIONS[1], "warn"), (SESSIONS[2], "error")}
    assert len(next(i for i in issues if i.severity == "error").observed["versions"]) == 2


def test_restatement_is_reported_and_values_compared():
    offered = history([100, 101]).drop(columns=["vendor_adj_close", "ingestion_run_id"])
    stored = offered.assign(close=[100.0, 100.0])
    issues = restatements(offered, stored)
    assert [(i.trade_date, list(i.observed["changes"])) for i in issues] == [(SESSIONS[1], ["close"])]
