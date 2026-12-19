"""The engine against a real database: batch vs incremental, lineage, and no look-ahead
across the whole pipeline (ingest -> clean layer -> engine -> stored outputs)."""

from datetime import date, datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import psycopg
import pytest

from tests.fakes import FakeVendor, random_walk
from trendpipe.config import load_config
from trendpipe.engine.runner import RunMismatch, advance, backtest
from trendpipe.etl.calendar import build_calendar
from trendpipe.etl.pipeline import ingest
from trendpipe.universe import load_snapshot, read_snapshot

pytestmark = pytest.mark.db

ROOT = Path(__file__).resolve().parents[1]
SPECIALS = ROOT / "data" / "calendar" / "nse_special_sessions.csv"
_base = load_config(ROOT / "config" / "strategy.yaml")
CONFIG = _base.model_copy(update={
    "data": _base.data.model_copy(update={"start_date": date(2023, 1, 1)}),
    "ingestion": _base.ingestion.model_copy(update={
        "requests_per_second": 1000.0, "max_attempts": 2, "backoff_base_seconds": 0.0, "max_workers": 4,
        "special_sessions_file": SPECIALS}),
})
SESS = [d.cal_date for d in build_calendar(date(2023, 1, 1), date(2024, 6, 30), SPECIALS) if d.session == "regular"]
SYMBOLS = ["RELIANCE", "TCS", "INFY", "HDFCBANK", "ITC", "SBIN"]
IST = ZoneInfo("Asia/Kolkata")


def evening(d: date) -> datetime:
    return datetime.combine(d, time(21, 0), IST).astimezone(timezone.utc)


def make_vendor() -> FakeVendor:
    v = FakeVendor()
    for k, sym in enumerate(SYMBOLS):
        bars = random_walk(SESS, start_price=500 + 300 * k, seed=10 + k, daily_vol=0.012)
        trend = np.exp(np.linspace(0, 0.6 if k % 2 == 0 else -0.4, len(SESS)))   # some go up, some down
        bars[["open", "high", "low", "close"]] = bars[["open", "high", "low", "close"]].mul(trend, axis=0)
        v.add(f"{sym}.NS", bars)
    v.add("NIFTYBEES.NS", random_walk(SESS, start_price=200, seed=99, daily_vol=0.009))
    # Corporate actions and a bad tick, so the run exercises factors and quarantine.
    reliance = v.truth["RELIANCE.NS"]
    reliance.loc[reliance.index < 250, ["open", "high", "low", "close"]] *= 2.0
    v.splits["RELIANCE.NS"] = {SESS[250]: 2.0}
    v.dividends["TCS.NS"] = {SESS[230]: 15.0}
    infy = v.truth["INFY.NS"]
    infy.loc[300, "close"] *= 1.7
    infy.loc[300, "high"] = infy.loc[300, "close"] * 1.001
    return v


def load_data(conn, vendor, through):
    return ingest(conn, CONFIG, vendor, symbols=SYMBOLS + ["NIFTYBEES"], end=through, now=evening(through),
                  sleep=lambda s: None)


@pytest.fixture
def db(conn: psycopg.Connection) -> psycopg.Connection:
    load_snapshot(conn, read_snapshot(ROOT / CONFIG.universe.snapshot_file, index_code="NIFTY50"),
                  CONFIG.universe.benchmarks)
    return conn


OUTPUTS = {
    "signal": "trade_date, instrument_id, n_bars, sma_fast, sma_slow, signal",
    "target_weight": "trade_date, instrument_id, vol_20d, raw_weight, target_weight",
    "portfolio_daily": "trade_date, gross_return, cost_return, net_return, turnover, gross_exposure, cash_weight, "
                       "n_long, nav_gross, nav_net, benchmark_return",
}


def stored(conn, table, run_id, until=None):
    cols = OUTPUTS[table]
    order = "trade_date, instrument_id" if "instrument_id" in cols else "trade_date"
    return conn.execute(
        f"SELECT {cols} FROM {table} WHERE run_id = %s AND (%s::date IS NULL OR trade_date <= %s) ORDER BY {order}",
        (run_id, until, until)).fetchall()


def test_batch_and_incremental_store_identical_rows(db):
    load_data(db, make_vendor(), SESS[-1])
    full = backtest(db, CONFIG)
    part = backtest(db, CONFIG, until=SESS[-21])
    days = advance(db, CONFIG, part.run_id)
    assert days == SESS[-20:]

    assert full.metrics["strategy_net"]["total_return"] != 0                     # the strategy did trade
    assert db.execute("SELECT count(*) FROM target_weight WHERE run_id = %s", (full.run_id,)).fetchone()[0] > 100
    for table in OUTPUTS:
        a, b = stored(db, table, full.run_id), stored(db, table, part.run_id)
        assert len(a) == len(b) > 0
        assert a == b, f"{table} differs between batch and incremental"          # exact, not approximate

    assert advance(db, CONFIG, part.run_id) == []                                  # nothing new: nothing done


def test_changing_data_after_t_changes_no_stored_output_up_to_t(db):
    # t is away from INFY's bad tick (row 300). On the bad tick itself, the output does change
    # once the next bar confirms the spike: data cleaning, unlike the engine, judges day t
    # with day t+1. See docs/engine.md, "Point-in-time".
    k = 320
    t = SESS[k]
    vendor = make_vendor()
    load_data(db, vendor, t)
    before = backtest(db, CONFIG)
    # A different future: every later price shocked.
    for sym, bars in vendor.truth.items():
        later = bars.index > k
        shock = np.exp(np.random.default_rng(len(sym)).normal(0, 0.05, later.sum())).cumprod()
        bars.loc[later, ["open", "high", "low", "close"]] = bars.loc[later, ["open", "high", "low", "close"]].mul(
            shock, axis=0)
    load_data(db, vendor, SESS[-1])
    after = backtest(db, CONFIG)
    for table in OUTPUTS:
        assert stored(db, table, before.run_id, t) == stored(db, table, after.run_id, t), table


def test_every_run_records_its_config_code_and_input(db):
    load_data(db, make_vendor(), SESS[-1])
    a = backtest(db, CONFIG)
    b = backtest(db, CONFIG)
    rows = db.execute("SELECT run_id, config_hash, code_version, data_watermark, config FROM strategy_run "
                      "WHERE run_id = ANY(%s)", ([a.run_id, b.run_id],)).fetchall()
    (_, h1, v1, w1, cfg1), (_, h2, v2, w2, cfg2) = rows
    assert h1 == h2 == CONFIG.strategy.config_hash() and v1 == v2
    assert w1["input_sha256"] == w2["input_sha256"] and w1["through"] == str(SESS[-1])
    assert cfg1["strategy"]["cost_bps"] == 10.0
    assert stored(db, "portfolio_daily", a.run_id) == stored(db, "portfolio_daily", b.run_id)   # deterministic


def test_a_run_cannot_be_advanced_with_a_different_config(db):
    load_data(db, make_vendor(), SESS[-1])
    run = backtest(db, CONFIG, until=SESS[-5])
    cheaper = CONFIG.model_copy(update={"strategy": CONFIG.strategy.model_copy(update={"cost_bps": 5.0})})
    with pytest.raises(RunMismatch, match="start a new backtest"):
        advance(db, cheaper, run.run_id)
