"""Ingestion end to end against a real database, with the offline fake vendor."""

from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import psycopg
import pytest

from tests.fakes import FakeVendor, random_walk
from trendpipe.config import load_config
from trendpipe.etl import store
from trendpipe.etl.calendar import build_calendar
from trendpipe.etl.dq import ALL_CHECKS
from trendpipe.etl.pipeline import IngestionLocked, accept_issue, ingest, recheck
from trendpipe.etl.sources import PermanentSourceError
from trendpipe.universe import load_snapshot, read_snapshot

pytestmark = pytest.mark.db

ROOT = Path(__file__).resolve().parents[1]
SPECIALS = ROOT / "data" / "calendar" / "nse_special_sessions.csv"
_base = load_config(ROOT / "config" / "strategy.yaml")
CONFIG = _base.model_copy(update={
    "data": _base.data.model_copy(update={"start_date": date(2024, 1, 1)}),
    "ingestion": _base.ingestion.model_copy(update={
        "requests_per_second": 1000.0, "max_attempts": 3, "backoff_base_seconds": 0.0,
        "max_workers": 3, "special_sessions_file": SPECIALS}),
})
SESS = [d.cal_date for d in build_calendar(date(2024, 1, 1), date(2024, 4, 30), SPECIALS) if d.session == "regular"]
SYMBOLS = ["RELIANCE", "TCS", "INFY"]
IST = ZoneInfo("Asia/Kolkata")


def evening(d: date) -> datetime:
    return datetime.combine(d, time(21, 0), IST).astimezone(timezone.utc)


@pytest.fixture
def db(conn: psycopg.Connection) -> psycopg.Connection:
    snapshot = read_snapshot(ROOT / CONFIG.universe.snapshot_file, index_code="NIFTY50")
    load_snapshot(conn, snapshot, CONFIG.universe.benchmarks)
    return conn


@pytest.fixture
def vendor() -> FakeVendor:
    v = FakeVendor()
    for seed, sym in enumerate(SYMBOLS):
        v.add(f"{sym}.NS", random_walk(SESS, start_price=1000 + 500 * seed, seed=seed))
    return v


def ingest_through(conn, vendor, d, **kw):
    return ingest(conn, CONFIG, vendor, symbols=SYMBOLS, end=d, now=evening(d), sleep=lambda s: None, **kw)


def count(conn, sql, *params):
    return conn.execute(sql, params).fetchone()[0]


def raw_closes(conn, symbol):
    return dict(conn.execute(
        "SELECT r.trade_date, r.close FROM bar_daily_raw r JOIN instrument i USING (instrument_id) "
        "WHERE i.symbol = %s ORDER BY 1", (symbol,)).fetchall())


def clean(conn, symbol):
    return conn.execute(
        "SELECT b.trade_date, b.close, b.adj_close FROM bar_daily b JOIN instrument i USING (instrument_id) "
        "WHERE i.symbol = %s ORDER BY 1", (symbol,)).fetchall()


def issues(conn, symbol):
    return {(c, d, s, q) for c, d, s, q in conn.execute(
        "SELECT check_name, trade_date, severity, quarantined FROM dq_issue d JOIN instrument i USING (instrument_id) "
        "WHERE i.symbol = %s AND d.status = 'open'", (symbol,)).fetchall()}


# ---------------------------------------------------------------- idempotent and incremental

def test_rerun_fetches_nothing_and_inserts_nothing(db, vendor):
    first = ingest_through(db, vendor, SESS[39])
    assert (first.status, first.mode, first.rows_inserted) == ("succeeded", "backfill", 3 * 40)

    vendor.calls.clear()
    second = ingest_through(db, vendor, SESS[39])
    assert vendor.calls == []                       # nothing missing, so not a single request
    assert (second.status, second.up_to_date, second.rows_inserted) == ("succeeded", 3, 0)
    assert count(db, "SELECT count(*) FROM bar_daily_raw") == 120
    assert count(db, "SELECT count(*) FROM bar_daily") == 120


def test_incremental_run_fetches_only_the_new_sessions(db, vendor):
    ingest_through(db, vendor, SESS[29])
    vendor.calls.clear()
    s = ingest_through(db, vendor, SESS[31])
    assert sorted(c[1] for c in vendor.calls) == [SESS[29] + timedelta(days=1)] * 3
    assert (s.mode, s.rows_inserted) == ("incremental", 6)


def test_empty_latest_row_is_not_stored_and_is_fetched_again(db, vendor):
    t = vendor.truth["TCS.NS"]
    real = t.loc[39, ["open", "high", "low", "close"]].copy()
    t.loc[39, ["open", "high", "low", "close"]] = np.nan          # the vendor has no data yet
    ingest_through(db, vendor, SESS[39])
    assert max(raw_closes(db, "TCS")) == SESS[38]
    assert {(c, d) for c, d, *_ in issues(db, "TCS")} == {("empty_bar", SESS[39]), ("calendar_gap", SESS[39])}

    t.loc[39, ["open", "high", "low", "close"]] = real            # ... and now it has
    vendor.calls.clear()
    ingest_through(db, vendor, SESS[39])
    assert [(c[0], c[1]) for c in vendor.calls] == [("TCS.NS", SESS[38] + timedelta(days=1))]
    assert max(raw_closes(db, "TCS")) == SESS[39]
    assert issues(db, "TCS") == set()                              # both issues resolved


def test_unfinished_session_is_not_stored(db, vendor):
    lunchtime = datetime.combine(SESS[39], time(13, 0), IST).astimezone(timezone.utc)
    s = ingest(db, CONFIG, vendor, symbols=SYMBOLS, now=lunchtime, sleep=lambda s: None)
    assert s.eval_end == SESS[38]
    assert max(raw_closes(db, "TCS")) == SESS[38]


# ---------------------------------------------------------------- data quality in the pipeline

def test_bad_rows_are_stored_quarantined_and_kept_out_of_the_clean_layer(db, vendor):
    t = vendor.truth["RELIANCE.NS"]
    t.loc[5, ["open", "high", "low", "close"]] = 0.0                                 # non-positive
    t.loc[10, "high"] = t.loc[10, "low"] * 0.98                                      # high below low
    t.loc[20, ["open", "high", "low", "close"]] = t.loc[19, "close"]                 # vendor-filled bar
    t.loc[20, "volume"] = 0
    t.loc[25, "close"] *= 1.6                                                        # bad tick
    t.loc[25, "high"] = t.loc[25, "close"] * 1.001
    dropped = t.loc[30, "trade_date"]
    vendor.truth["RELIANCE.NS"] = t.drop(index=30)                                    # gap
    dup = t.loc[15].to_dict() | {"close": t.loc[15, "close"] * 1.01, "high": t.loc[15, "high"] * 1.02,
                                 "adj_close": t.loc[15, "close"] * 1.01}
    saturday = date(2024, 2, 10)
    vendor.extra_rows["RELIANCE.NS"] = [
        dup,                                                                         # conflicting duplicate
        {"trade_date": saturday, "open": 1000.0, "high": 1000.0, "low": 1000.0, "close": 1000.0,
         "adj_close": 1000.0, "volume": 0.0},                                        # off-calendar
    ]

    s = ingest_through(db, vendor, SESS[39])
    assert s.status == "succeeded"
    expected_q = {("non_positive_price", SESS[5]), ("ohlc_consistency", SESS[10]), ("duplicate", SESS[15]),
                  ("stale_bar", SESS[20]), ("price_spike", SESS[25]), ("off_calendar", saturday)}
    found = issues(db, "RELIANCE")
    assert {(c, d) for c, d, _, q in found if q} == expected_q
    assert ("calendar_gap", dropped, "warn", False) in found
    assert not any(c == "extreme_return" for c, *_ in found)   # neighbours of bad rows are not blamed

    raw_dates = set(raw_closes(db, "RELIANCE"))
    clean_dates = {d for d, *_ in clean(db, "RELIANCE")}
    bad_dates = {d for _, d in expected_q}
    assert bad_dates <= raw_dates                  # stored, not dropped
    assert not bad_dates & clean_dates             # but not used
    assert len(clean_dates) == len(raw_dates) - len(bad_dates)

    run = db.execute("SELECT rows_quarantined FROM ingestion_run WHERE ingestion_run_id = %s", (s.run_id,)).fetchone()
    assert run[0] == 6
    checks = {r[0] for r in db.execute("SELECT check_name FROM dq_check_run WHERE ingestion_run_id = %s", (s.run_id,))}
    assert checks == set(ALL_CHECKS) - {"corporate_action"} | ({"corporate_action"} & checks)


def test_spike_is_confirmed_when_the_next_bar_arrives(db, vendor):
    t = vendor.truth["TCS.NS"]
    t.loc[29, "close"] *= 1.6
    t.loc[29, "high"] = t.loc[29, "close"] * 1.001
    ingest_through(db, vendor, SESS[29])        # the spike is the last bar: cannot be confirmed yet
    assert {(c, s) for c, d, s, _ in issues(db, "TCS") if d == SESS[29]} == {("extreme_return", "warn")}
    ingest_through(db, vendor, SESS[30])        # the next bar reverses it
    assert {(c, s) for c, d, s, _ in issues(db, "TCS") if d == SESS[29]} == {("price_spike", "error")}
    assert SESS[29] not in {d for d, *_ in clean(db, "TCS")}


def test_accepting_an_issue_brings_the_row_back(db, vendor):
    t = vendor.truth["INFY.NS"]
    t.loc[12, "close"] *= 1.6
    t.loc[12, "high"] = t.loc[12, "close"] * 1.001
    ingest_through(db, vendor, SESS[39])
    issue_id = count(db, "SELECT dq_issue_id FROM dq_issue WHERE check_name = 'price_spike'")
    accept_issue(db, CONFIG, issue_id, "checked against the exchange bhavcopy")
    assert SESS[12] in {d for d, *_ in clean(db, "INFY")}
    recheck(db, CONFIG, "yfinance", symbols=["INFY"])
    assert count(db, "SELECT status FROM dq_issue WHERE dq_issue_id = %s", issue_id) == "accepted"


# ---------------------------------------------------------------- corporate actions

def _with_split(bars, ex_index, ratio=2.0):
    """As-traded history where prices fall by `ratio` from the ex-date on."""
    b = bars.copy()
    pre = b.index < ex_index
    b.loc[pre, ["open", "high", "low", "close"]] *= ratio
    b.loc[pre, "volume"] /= ratio
    return b


def _max_abs_log_return(rows):
    adj = np.array([a for _, _, a in rows])
    return float(np.max(np.abs(np.diff(np.log(adj)))))


def test_split_in_history_is_undone_and_adjusted_series_is_continuous(db, vendor):
    truth = _with_split(vendor.truth["RELIANCE.NS"], 20)
    vendor.add("RELIANCE.NS", truth, splits={SESS[20]: 2.0})
    ingest_through(db, vendor, SESS[39])

    stored = raw_closes(db, "RELIANCE")
    expected = dict(zip(truth["trade_date"], truth["close"]))
    assert all(stored[d] == pytest.approx(expected[d], rel=1e-12) for d in stored)   # as traded
    assert db.execute("SELECT split_factor FROM adjustment_factor").fetchone()[0] == 0.5
    assert _max_abs_log_return(clean(db, "RELIANCE")) < 0.06
    assert not {c for c, *_ in issues(db, "RELIANCE")} & {"extreme_return", "vendor_mismatch"}


def test_split_arriving_in_a_later_run_gives_the_same_raw_prices(db, vendor):
    truth = _with_split(vendor.truth["RELIANCE.NS"], 20)
    vendor.add("RELIANCE.NS", truth, splits={SESS[20]: 2.0})
    ingest_through(db, vendor, SESS[19])          # before the split: the vendor has nothing to adjust
    ingest_through(db, vendor, SESS[39])          # the split arrives in the incremental window

    stored = raw_closes(db, "RELIANCE")
    expected = dict(zip(truth["trade_date"], truth["close"]))
    assert all(stored[d] == pytest.approx(expected[d], rel=1e-12) for d in stored)
    assert _max_abs_log_return(clean(db, "RELIANCE")) < 0.06


def test_dividend_factor_matches_the_previous_close(db, vendor):
    truth = vendor.truth["TCS.NS"]
    vendor.add("TCS.NS", truth, dividends={SESS[15]: 20.0})
    ingest_through(db, vendor, SESS[39])
    factor = db.execute("SELECT dividend_factor FROM adjustment_factor").fetchone()[0]
    assert factor == pytest.approx(1 - 20.0 / truth.loc[14, "close"])
    rows = {d: (c, a) for d, c, a in clean(db, "TCS")}
    assert rows[SESS[14]][1] == pytest.approx(rows[SESS[14]][0] * factor)
    assert rows[SESS[15]][1] == pytest.approx(rows[SESS[15]][0])
    assert "vendor_mismatch" not in {c for c, *_ in issues(db, "TCS")}


# ---------------------------------------------------------------- failures and recovery

def test_retries_then_partial_failure_then_recovery(db, vendor):
    vendor.failures["RELIANCE.NS"] = [ConnectionError("reset by peer"), TimeoutError("read timeout")]
    vendor.failures["INFY.NS"] = [PermanentSourceError("ticker not found")]
    s = ingest_through(db, vendor, SESS[39])
    assert s.status == "partial" and list(s.failed) == ["INFY"]
    items = {sym: (st, n) for sym, st, n in db.execute(
        "SELECT i.symbol, it.status, it.attempts FROM ingestion_run_item it JOIN instrument i USING (instrument_id) "
        "WHERE it.ingestion_run_id = %s", (s.run_id,)).fetchall()}
    assert items == {"RELIANCE": ("succeeded", 3), "TCS": ("succeeded", 1), "INFY": ("failed", 1)}

    vendor.calls.clear()
    again = ingest_through(db, vendor, SESS[39])
    assert [c[0] for c in vendor.calls] == ["INFY.NS"]
    assert again.status == "succeeded"


def test_run_left_running_by_a_crash_is_marked_failed(db, vendor):
    orphan = count(db, "INSERT INTO ingestion_run (job, source, mode, code_version, config_hash) "
                       "VALUES ('bars_daily', 'yfinance', 'incremental', 'x', 'x') RETURNING ingestion_run_id")
    ingest_through(db, vendor, SESS[9])
    status, error = db.execute("SELECT status, error FROM ingestion_run WHERE ingestion_run_id = %s",
                               (orphan,)).fetchone()
    assert status == "failed" and "orphaned" in error


def test_concurrent_ingestion_is_refused(db, vendor, migrated_db):
    with psycopg.connect(migrated_db, autocommit=True) as other:
        other.execute("SELECT pg_advisory_lock(%s)", (store.lock_key("ingest:yfinance"),))
        with pytest.raises(IngestionLocked):
            ingest_through(db, vendor, SESS[9])
    assert vendor.calls == []
