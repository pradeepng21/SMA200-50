"""The schema's guarantees, exercised against a real database.

Each test states one rule the database enforces, so that an application bug cannot
violate it.
"""

from datetime import date

import psycopg
import pytest
from psycopg import errors

pytestmark = pytest.mark.db


@pytest.fixture
def ids(conn: psycopg.Connection) -> dict[str, int]:
    instrument_id = conn.execute(
        "INSERT INTO instrument (isin, symbol, name, asset_class) "
        "VALUES ('INE002A01018', 'RELIANCE', 'Reliance Industries Ltd.', 'equity') RETURNING instrument_id"
    ).fetchone()[0]
    run_id = conn.execute(
        "INSERT INTO ingestion_run (job, source, mode, code_version, config_hash) "
        "VALUES ('bars_daily', 'yfinance', 'backfill', 'test', 'test') RETURNING ingestion_run_id"
    ).fetchone()[0]
    return {"instrument": instrument_id, "run": run_id}


def _insert_raw(conn, ids, trade_date, o, h, l, c, v=1000):
    conn.execute(
        "INSERT INTO bar_daily_raw (instrument_id, source, trade_date, open, high, low, close, volume, ingestion_run_id) "
        "VALUES (%s, 'yfinance', %s, %s, %s, %s, %s, %s, %s)",
        (ids["instrument"], trade_date, o, h, l, c, v, ids["run"]),
    )


def _insert_clean(conn, ids, trade_date, o, h, l, c, factor=1.0):
    conn.execute(
        "INSERT INTO bar_daily (instrument_id, trade_date, open, high, low, close, volume, adj_factor, "
        "source, raw_ingestion_run_id, built_by_run_id) "
        "VALUES (%s, %s, %s, %s, %s, %s, 1000, %s, 'yfinance', %s, %s)",
        (ids["instrument"], trade_date, o, h, l, c, factor, ids["run"], ids["run"]),
    )


# Raw layer: bad data must be storable, so that it can be quarantined and reported.

def test_raw_layer_accepts_inconsistent_and_non_positive_prices(conn, ids):
    _insert_raw(conn, ids, date(2024, 1, 2), 100, 90, 95, 101)   # high below low and close
    _insert_raw(conn, ids, date(2024, 1, 3), 0, 0, 0, 0)         # non-positive
    _insert_raw(conn, ids, date(2024, 1, 4), None, None, None, None)
    assert conn.execute("SELECT count(*) FROM bar_daily_raw").fetchone()[0] == 3


def test_raw_layer_cannot_hold_duplicates(conn, ids):
    _insert_raw(conn, ids, date(2024, 1, 2), 100, 105, 99, 104)
    with pytest.raises(errors.UniqueViolation):
        with conn.transaction():
            _insert_raw(conn, ids, date(2024, 1, 2), 100, 105, 99, 104)


def test_idempotent_insert_pattern_keeps_one_row(conn, ids):
    sql = (
        "INSERT INTO bar_daily_raw (instrument_id, source, trade_date, open, high, low, close, volume, ingestion_run_id) "
        "VALUES (%s, 'yfinance', '2024-01-02', 100, 105, 99, 104, 1000, %s) ON CONFLICT DO NOTHING"
    )
    first = conn.execute(sql, (ids["instrument"], ids["run"])).rowcount
    second = conn.execute(sql, (ids["instrument"], ids["run"])).rowcount
    assert (first, second) == (1, 0)


# Clean layer: the hard DQ rules are repeated as CHECKs, the last line of defence.

@pytest.mark.parametrize(
    "ohlc, constraint",
    [
        ((100, 105, 101, 104), "bar_daily_ohlc"),      # low above open
        ((100, 103, 99, 104), "bar_daily_ohlc"),       # close above high
        ((0, 0, 0, 0), "bar_daily_positive"),
        ((-5, 1, -6, 1), "bar_daily_positive"),
    ],
)
def test_clean_layer_rejects_rows_that_break_price_invariants(conn, ids, ohlc, constraint):
    with pytest.raises(errors.CheckViolation, match=constraint):
        with conn.transaction():
            _insert_clean(conn, ids, date(2024, 1, 2), *ohlc)


def test_adjusted_prices_are_derived_and_cannot_drift(conn, ids):
    _insert_clean(conn, ids, date(2024, 1, 2), 200, 210, 190, 204, factor=0.5)  # before a 1:2 split
    row = conn.execute("SELECT adj_open, adj_high, adj_low, adj_close FROM bar_daily").fetchone()
    assert row == (100, 105, 95, 102)
    conn.execute("UPDATE bar_daily SET adj_factor = 0.25")
    assert conn.execute("SELECT adj_close FROM bar_daily").fetchone()[0] == 51
    with pytest.raises(errors.GeneratedAlways):
        with conn.transaction():
            conn.execute("UPDATE bar_daily SET adj_close = 999")


# Reference data

def test_index_membership_intervals_cannot_overlap(conn, ids):
    insert = (
        "INSERT INTO index_membership (index_code, instrument_id, valid_from, valid_to, source) "
        "VALUES ('NIFTY50', %s, %s, %s, 'test')"
    )
    conn.execute(insert, (ids["instrument"], date(2015, 1, 1), date(2020, 3, 19)))
    conn.execute(insert, (ids["instrument"], date(2020, 3, 19), None))   # adjacent: allowed, half-open
    with pytest.raises(errors.ExclusionViolation):
        with conn.transaction():
            conn.execute(insert, (ids["instrument"], date(2019, 6, 1), date(2019, 12, 1)))


def test_equities_need_a_valid_isin(conn):
    with pytest.raises(errors.CheckViolation, match="instrument_isin_format"):
        with conn.transaction():
            conn.execute(
                "INSERT INTO instrument (isin, symbol, name, asset_class) VALUES ('BAD', 'X', 'X', 'equity')"
            )
    with pytest.raises(errors.CheckViolation, match="instrument_equity_isin"):
        with conn.transaction():
            conn.execute("INSERT INTO instrument (symbol, name, asset_class) VALUES ('Y', 'Y', 'equity')")


def test_calendar_trading_flag_follows_session(conn):
    conn.execute(
        "INSERT INTO trading_calendar (exchange, cal_date, session, source) VALUES "
        "('NSE', '2026-01-26', 'holiday', 't'), ('NSE', '2026-01-27', 'regular', 't'), "
        "('NSE', '2025-10-21', 'special', 't')"
    )
    rows = dict(conn.execute("SELECT session, is_trading_day FROM trading_calendar").fetchall())
    assert rows == {"holiday": False, "regular": True, "special": True}


# Operations

def test_only_one_running_ingestion_per_job(conn, ids):
    with pytest.raises(errors.UniqueViolation, match="ingestion_run_one_running"):
        with conn.transaction():
            conn.execute(
                "INSERT INTO ingestion_run (job, source, mode, code_version, config_hash) "
                "VALUES ('bars_daily', 'yfinance', 'incremental', 'test', 'test')"
            )


def test_a_run_cannot_finish_without_a_timestamp(conn, ids):
    with pytest.raises(errors.CheckViolation, match="ingestion_run_finish"):
        with conn.transaction():
            conn.execute("UPDATE ingestion_run SET status = 'succeeded' WHERE ingestion_run_id = %s", (ids["run"],))


def test_dq_issue_is_unique_per_problem_and_quarantine_requires_error(conn, ids):
    insert = (
        "INSERT INTO dq_issue (check_name, severity, instrument_id, trade_date, source, quarantined, "
        "message, first_seen_run_id, last_seen_run_id) "
        "VALUES ('ohlc_consistency', %s, %s, '2024-01-02', 'yfinance', %s, 'low > open', %s, %s)"
    )
    conn.execute(insert, ("error", ids["instrument"], True, ids["run"], ids["run"]))
    with pytest.raises(errors.UniqueViolation):
        with conn.transaction():
            conn.execute(insert, ("error", ids["instrument"], True, ids["run"], ids["run"]))
    with pytest.raises(errors.CheckViolation, match="dq_issue_quarantine_is_error"):
        with conn.transaction():
            conn.execute(insert.replace("ohlc_consistency", "stale_price"),
                         ("warn", ids["instrument"], True, ids["run"], ids["run"]))


# Strategy and streaming outputs

@pytest.fixture
def strategy_run(conn) -> str:
    return conn.execute(
        "INSERT INTO strategy_run (run_type, strategy, config, config_hash, code_version) "
        "VALUES ('backtest', 'sma_50_200_invvol', '{}', repeat('a', 64), 'test') RETURNING run_id"
    ).fetchone()[0]


def test_a_live_run_must_name_its_consumer_group_and_start(conn):
    with pytest.raises(errors.CheckViolation, match="strategy_run_live"):
        with conn.transaction():
            conn.execute("INSERT INTO strategy_run (run_type, strategy, config, config_hash, code_version) "
                         "VALUES ('live_sim', 's', '{}', repeat('a', 64), 'test')")


def test_target_weight_cannot_exceed_its_uncapped_weight(conn, ids, strategy_run):
    with pytest.raises(errors.CheckViolation, match="target_weight_capped"):
        with conn.transaction():
            conn.execute(
                "INSERT INTO target_weight (run_id, trade_date, instrument_id, vol_20d, raw_weight, target_weight) "
                "VALUES (%s, '2024-01-02', %s, 0.01, 0.08, 0.10)",
                (strategy_run, ids["instrument"]),
            )


def test_order_intent_replay_is_an_upsert_not_a_second_order(conn, ids, strategy_run):
    upsert = (
        "INSERT INTO order_intent (run_id, decision_date, instrument_id, side, current_weight, "
        "target_weight, delta_weight, status) VALUES (%s, '2024-01-02', %s, 'BUY', 0, 0.1, 0.1, 'accepted') "
        "ON CONFLICT (run_id, decision_date, instrument_id) DO NOTHING"
    )
    conn.execute(upsert, (strategy_run, ids["instrument"]))
    conn.execute(upsert, (strategy_run, ids["instrument"]))   # the consumer re-processes after a crash
    assert conn.execute("SELECT count(*) FROM order_intent").fetchone()[0] == 1


def test_order_side_must_match_the_weight_change(conn, ids, strategy_run):
    with pytest.raises(errors.CheckViolation, match="order_intent_delta"):
        with conn.transaction():
            conn.execute(
                "INSERT INTO order_intent (run_id, decision_date, instrument_id, side, current_weight, "
                "target_weight, delta_weight, status) VALUES (%s, '2024-01-02', %s, 'SELL', 0, 0.1, 0.1, 'accepted')",
                (strategy_run, ids["instrument"]),
            )


def test_rejected_intent_needs_a_reason(conn, ids, strategy_run):
    with pytest.raises(errors.CheckViolation, match="order_intent_reason"):
        with conn.transaction():
            conn.execute(
                "INSERT INTO order_intent (run_id, decision_date, instrument_id, side, current_weight, "
                "target_weight, delta_weight, status) VALUES (%s, '2024-01-02', %s, 'BUY', 0, 0.12, 0.12, 'rejected')",
                (strategy_run, ids["instrument"]),
            )


def test_portfolio_level_risk_breach_is_logged_once(conn, strategy_run):
    insert = (
        "INSERT INTO risk_breach (run_id, decision_date, check_name, instrument_id, limit_value, observed_value, reason) "
        "VALUES (%s, '2024-01-02', 'gross_cap', NULL, 1.0, 1.05, %s)"
    )
    params = (strategy_run, "gross exposure 105% > 100%")
    conn.execute(insert, params)
    with pytest.raises(errors.UniqueViolation):   # NULLS NOT DISTINCT: NULL instrument still collides
        with conn.transaction():
            conn.execute(insert, params)
