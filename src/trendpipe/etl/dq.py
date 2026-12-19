"""Data-quality checks.

Two kinds, both pure functions with no database access:

* batch checks run on a vendor response before it is stored: duplicate dates and
  restated values for dates already stored. The raw table's key makes a duplicate
  impossible to store, so this is the only place it can be seen.
* series checks run on one instrument's stored history after every load.

    hard (row-level, quarantined)   missing_value, non_positive_price, ohlc_consistency,
                                    off_calendar, stale_bar
    return-based                    price_spike (quarantined), extreme_return, stale_run,
                                    vendor_mismatch (reported)
    coverage                        calendar_gap (reported; there is no row to quarantine)
    corporate actions               corporate_action (a factor that could not be applied)

severity 'error' means quarantined: the row stays in raw, is excluded from the clean layer,
and is listed in dq_issue until it is accepted or resolved. 'warn' is reported, never
hidden, and doesn't block the row. Nothing is dropped or forward-filled.

Return-based checks run on adjusted closes (corporate actions already applied), so a
1:2 split is not a -50% "return", and only on rows that passed the hard checks, so one
zero price doesn't put an extreme return on both of its neighbours.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date

import numpy as np
import pandas as pd

from trendpipe.config import DQConfig
from trendpipe.etl.adjust import ActionRow, Factor, compute_factors, cumulative_factor
from trendpipe.etl.calendar import Calendar

PRICE_COLUMNS = ["open", "high", "low", "close"]

HARD_CHECKS = ("missing_value", "non_positive_price", "ohlc_consistency", "off_calendar", "stale_bar")
RETURN_CHECKS = ("price_spike", "extreme_return", "stale_run", "vendor_mismatch")
SERIES_CHECKS = HARD_CHECKS + RETURN_CHECKS + ("calendar_gap", "corporate_action")
BATCH_CHECKS = ("empty_bar", "duplicate", "vendor_restatement")
ALL_CHECKS = BATCH_CHECKS + SERIES_CHECKS

# The clean layer's CHECK constraints cannot hold these rows, so a human may not accept them.
NOT_ACCEPTABLE = frozenset({"missing_value", "non_positive_price", "ohlc_consistency"})

_REL_EPS = 1e-9   # float noise from undoing split adjustment, not a data problem


@dataclass(frozen=True)
class Issue:
    check: str
    trade_date: date
    severity: str            # warn | error
    message: str
    observed: dict = field(default_factory=dict)

    @property
    def quarantined(self) -> bool:
        return self.severity == "error"


def _clean(value: object) -> object:
    """JSON-safe scalar: numpy -> python, NaN/NA -> None."""
    if value is None or value is pd.NA:
        return None
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        return None if math.isnan(value) else float(value)
    return value


def _row(df: pd.DataFrame, i: int, cols: Sequence[str] = ("open", "high", "low", "close", "volume")) -> dict:
    return {c: _clean(df[c].iat[i]) for c in cols if c in df.columns}


# ---------------------------------------------------------------- batch checks

def split_empty(bars: pd.DataFrame) -> tuple[pd.DataFrame, list[Issue]]:
    """Set aside rows with no prices at all and report them.

    Yahoo sends these for dates it has no data for yet (8 stocks on the latest session in
    the first real backfill) and for some holidays. Storing one would make it permanent,
    because the incremental loader never re-requests a stored date. Not storing it means it
    is requested again for as long as it is the latest date, until the vendor fills it.
    """
    empty = bars[PRICE_COLUMNS].isna().all(axis=1).to_numpy()
    issues = [Issue("empty_bar", d, "warn", "vendor sent a row with no prices; not stored, so it will be "
                    "requested again while it is the latest date") for d in bars["trade_date"][empty]]
    return bars[~empty].reset_index(drop=True), issues


def dedupe(bars: pd.DataFrame) -> tuple[pd.DataFrame, list[Issue]]:
    """Keep the first row per date. Identical repeats are reported as 'warn'. Conflicting
    ones are 'error': the stored first version is quarantined and every version is kept
    in the issue."""
    dup = bars["trade_date"].duplicated(keep=False).to_numpy()
    if not dup.any():
        return bars, []
    issues: list[Issue] = []
    compare = [c for c in ("open", "high", "low", "close", "volume") if c in bars.columns]
    for d, group in bars[dup].groupby("trade_date", sort=True):
        versions = [{c: _clean(v) for c, v in rec.items()} for rec in group[compare].to_dict("records")]
        distinct = {tuple(v.values()) for v in versions}
        if len(distinct) == 1:
            issues.append(Issue("duplicate", d, "warn", f"vendor sent {len(group)} identical rows; one kept",
                                {"count": len(group)}))
        else:
            issues.append(Issue("duplicate", d, "error",
                                f"vendor sent {len(group)} conflicting rows; the first is stored and quarantined",
                                {"versions": versions}))
    return bars.drop_duplicates("trade_date", keep="first").reset_index(drop=True), issues


def restatements(offered: pd.DataFrame, stored: pd.DataFrame) -> list[Issue]:
    """Rows offered for dates already stored, whose values differ. Stored values are kept."""
    if offered.empty or stored.empty:
        return []
    merged = offered.merge(stored, on="trade_date", suffixes=("_new", "_old"))
    issues = []
    for i in range(len(merged)):
        diffs = {}
        for c in PRICE_COLUMNS + ["volume"]:
            new, old = _clean(merged[f"{c}_new"].iat[i]), _clean(merged[f"{c}_old"].iat[i])
            if new is None and old is None:
                continue
            if new is None or old is None or not math.isclose(new, old, rel_tol=1e-6, abs_tol=1e-9):
                diffs[c] = {"stored": old, "offered": new}
        if diffs:
            issues.append(Issue("vendor_restatement", merged["trade_date"].iat[i], "warn",
                                f"vendor now reports different {', '.join(diffs)}; stored values kept",
                                {"changes": diffs}))
    return issues


# ---------------------------------------------------------------- series checks

@dataclass
class Evaluation:
    issues: list[Issue]
    checked: dict[str, int]        # rows evaluated per check, for dq_check_run
    factors: list[Factor]
    adj_factor: np.ndarray         # cumulative factor, aligned with the raw rows


def evaluate(
    raw: pd.DataFrame,
    actions: Sequence[ActionRow],
    cal: Calendar,
    *,
    evaluate_from: date,
    eval_end: date,
    cfg: DQConfig,
) -> Evaluation:
    """Check one instrument's raw history and derive its adjustment factors.

    raw: the instrument's full raw history, sorted by trade_date, one row per date, with
    open, high, low, close, volume, vendor_adj_close and ingestion_run_id. Rows before
    `evaluate_from` provide context (previous closes) and are not re-reported.
    """
    raw = raw.reset_index(drop=True)
    dates = raw["trade_date"].to_numpy()
    d64 = dates.astype("datetime64[D]")
    in_scope = (d64 >= np.datetime64(evaluate_from, "D")) & (d64 <= np.datetime64(eval_end, "D"))
    issues: list[Issue] = []

    hard_mask, hard_issues = _hard_checks(raw, cal)
    issues += hard_issues

    valid = ~hard_mask
    valid_closes = pd.Series(raw["close"].to_numpy(dtype="float64")[valid], index=dates[valid])
    factors, problems = compute_factors(actions, valid_closes)
    issues += [Issue("corporate_action", p.ex_date, "warn", p.message, p.observed) for p in problems]
    adj_factor = cumulative_factor(dates, factors)

    issues += _return_checks(raw, adj_factor, valid, cfg)
    issues += _gap_check(dates, cal, max(evaluate_from, dates[0]) if len(dates) else evaluate_from, eval_end)

    scoped = [i for i in issues if evaluate_from <= i.trade_date <= eval_end]
    n_scope = int(in_scope.sum())
    n_valid_scope = int((in_scope & valid).sum())
    checked = {c: n_scope for c in HARD_CHECKS}
    checked |= {c: n_valid_scope for c in RETURN_CHECKS}
    checked["calendar_gap"] = len(cal.regular_between(max(evaluate_from, dates[0]), eval_end)) if len(dates) else 0
    checked["corporate_action"] = sum(1 for a in actions if evaluate_from <= a.ex_date <= eval_end)
    return Evaluation(scoped, checked, factors, adj_factor)


def _hard_checks(raw: pd.DataFrame, cal: Calendar) -> tuple[np.ndarray, list[Issue]]:
    o, h, l, c = (raw[k].to_numpy(dtype="float64") for k in PRICE_COLUMNS)
    dates = raw["trade_date"].to_numpy()
    volume = raw["volume"]
    issues: list[Issue] = []

    missing = np.isnan(o) | np.isnan(h) | np.isnan(l) | np.isnan(c)
    with np.errstate(invalid="ignore"):
        nonpos = ~missing & ((o <= 0) | (h <= 0) | (l <= 0) | (c <= 0))
        lo_oc, hi_oc = np.minimum(o, c), np.maximum(o, c)
        eps = _REL_EPS * np.abs(hi_oc)
        ohlc_bad = ~missing & ~nonpos & ((l - lo_oc > eps) | (hi_oc - h > eps) | (l - h > eps))
        off_calendar = np.array([d not in cal.trading for d in dates], dtype=bool)
        prev_close = np.concatenate([[np.nan], c[:-1]])
        flat = np.isclose(o, c, rtol=_REL_EPS) & np.isclose(h, c, rtol=_REL_EPS) & np.isclose(l, c, rtol=_REL_EPS)
        no_volume = (volume.isna() | (volume.fillna(0) == 0)).to_numpy(dtype=bool)
        stale_bar = ~missing & flat & np.isclose(c, prev_close, rtol=_REL_EPS) & no_volume

    for i in np.flatnonzero(missing):
        cols = [k for k in PRICE_COLUMNS if np.isnan(raw[k].iat[i])]
        issues.append(Issue("missing_value", dates[i], "error", f"missing {', '.join(cols)}", _row(raw, i)))
    for i in np.flatnonzero(nonpos):
        bad = {k: _clean(raw[k].iat[i]) for k in PRICE_COLUMNS if raw[k].iat[i] <= 0}
        issues.append(Issue("non_positive_price", dates[i], "error",
                            "non-positive " + ", ".join(f"{k}={v:g}" for k, v in bad.items()), _row(raw, i)))
    for i in np.flatnonzero(ohlc_bad):
        issues.append(Issue("ohlc_consistency", dates[i], "error",
                            f"low {l[i]:g} / high {h[i]:g} do not bracket open {o[i]:g} and close {c[i]:g}",
                            _row(raw, i)))
    for i in np.flatnonzero(off_calendar):
        issues.append(Issue("off_calendar", dates[i], "error",
                            "bar on a day the NSE calendar marks closed", _row(raw, i)))
    for i in np.flatnonzero(stale_bar & ~off_calendar):
        issues.append(Issue("stale_bar", dates[i], "error",
                            f"open=high=low=close=previous close {c[i]:g} with no volume: a vendor-filled bar, not a trade",
                            _row(raw, i)))
    hard = missing | nonpos | ohlc_bad | off_calendar | stale_bar
    return hard, issues


def _log_returns(prices: np.ndarray) -> np.ndarray:
    r = np.full(len(prices), np.nan)
    if len(prices) > 1:
        r[1:] = np.diff(np.log(prices))
    return r


def _return_checks(raw: pd.DataFrame, adj_factor: np.ndarray, valid: np.ndarray, cfg: DQConfig) -> list[Issue]:
    idx = np.flatnonzero(valid)
    if len(idx) < 2:
        return []
    dates = raw["trade_date"].to_numpy()
    close = raw["close"].to_numpy(dtype="float64")
    adj = close[idx] * adj_factor[idx]
    issues: list[Issue] = []

    # 1. Spikes: a big move that is undone within a few sessions. The classic bad tick,
    #    or a short run of bad bars (NIFTYBEES 2019-12-19/20: two days at a tenth of
    #    the real price).
    r = _log_returns(adj)
    spike = np.zeros(len(r), dtype=bool)
    for i in np.flatnonzero(np.abs(np.nan_to_num(r)) > cfg.spike_return):
        if spike[i]:
            continue
        for j in range(i + 1, min(i + cfg.spike_max_bars, len(r) - 1) + 1):
            back = abs(r[j]) > cfg.spike_return and np.sign(r[j]) != np.sign(r[i])
            if back and abs(r[i : j + 1].sum()) < 0.5 * abs(r[i]):
                spike[i:j] = True
                for k in range(i, j):
                    issues.append(Issue(
                        "price_spike", dates[idx[k]], "error",
                        f"adjusted close moved {math.expm1(r[i]):+.1%} and came back {math.expm1(r[j]):+.1%} "
                        f"{j - i} session(s) later: bad tick(s)", _row(raw, idx[k]) | {"log_return": float(r[i])}))
                break

    # 2. Extreme moves, measured with the spikes taken out.
    keep = idx[~spike]
    adj_k = close[keep] * adj_factor[keep]
    r2 = _log_returns(adj_k)
    with np.errstate(invalid="ignore"):
        extreme = np.abs(r2) > cfg.extreme_return
    for k in np.flatnonzero(extreme):
        issues.append(Issue("extreme_return", dates[keep[k]], "warn",
                            f"adjusted close moved {math.expm1(r2[k]):+.1%} in one session with no corporate action "
                            "to explain it", _row(raw, keep[k]) | {"log_return": float(r2[k])}))

    # 3. Runs of identical closes: a vendor repeating the last price.
    same = np.concatenate([[False], np.isclose(close[keep][1:], close[keep][:-1], rtol=1e-12)])
    run = np.zeros(len(keep), dtype=int)
    for k in range(len(keep)):
        run[k] = run[k - 1] + 1 if k and same[k] else 1
    for k in np.flatnonzero(run >= cfg.stale_run):
        issues.append(Issue("stale_run", dates[keep[k]], "warn",
                            f"close {close[keep[k]]:g} unchanged for {run[k]} sessions", _row(raw, keep[k])))

    # 4. Our adjusted return against the vendor's, for neighbours from the same download
    #    (vendor adjusted closes from different downloads are not comparable).
    vadj = raw["vendor_adj_close"].to_numpy(dtype="float64")[keep]
    run_id = raw["ingestion_run_id"].to_numpy()[keep]
    with np.errstate(invalid="ignore", divide="ignore"):
        rv = np.concatenate([[np.nan], np.log(vadj[1:] / vadj[:-1])])
        same_run = np.concatenate([[False], run_id[1:] == run_id[:-1]])
        mismatch = same_run & np.isfinite(rv) & (np.abs(r2 - rv) > cfg.vendor_mismatch)
    for k in np.flatnonzero(mismatch):
        issues.append(Issue("vendor_mismatch", dates[keep[k]], "warn",
                            f"our adjusted return {math.expm1(r2[k]):+.2%} vs the vendor's {math.expm1(rv[k]):+.2%}: "
                            "a corporate action we have not recorded?",
                            {"ours": float(r2[k]), "vendor": float(rv[k])}))
    return issues


def _gap_check(dates: np.ndarray, cal: Calendar, start: date, end: date) -> list[Issue]:
    have = set(dates.tolist())
    return [Issue("calendar_gap", d, "warn", "no bar for a regular NSE session")
            for d in cal.regular_between(start, end) if d not in have]
