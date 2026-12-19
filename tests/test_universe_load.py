from dataclasses import replace
from pathlib import Path

import pytest

from trendpipe.config import load_config
from trendpipe.universe import UniverseError, load_snapshot, read_snapshot

pytestmark = pytest.mark.db

ROOT = Path(__file__).resolve().parents[1]
CONFIG = load_config(ROOT / "config" / "strategy.yaml")
SNAPSHOT = read_snapshot(ROOT / CONFIG.universe.snapshot_file, index_code="NIFTY50", expected_members=50)
BENCHMARKS = CONFIG.universe.benchmarks


def _count(conn, table):
    return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_loading_twice_changes_nothing_the_second_time(conn):
    first = load_snapshot(conn, SNAPSHOT, BENCHMARKS)
    counts = {t: _count(conn, t) for t in ("instrument", "vendor_symbol", "universe_snapshot", "universe_snapshot_member")}
    second = load_snapshot(conn, SNAPSHOT, BENCHMARKS)

    assert first.snapshot_created and first.instruments_inserted == 50 + len(BENCHMARKS)
    assert not second.snapshot_created
    assert (second.instruments_inserted, second.instruments_updated) == (0, 0)
    assert second.universe_snapshot_id == first.universe_snapshot_id
    assert counts == {t: _count(conn, t) for t in counts}
    assert counts == {"instrument": 52, "vendor_symbol": 52, "universe_snapshot": 1, "universe_snapshot_member": 50}


def test_a_different_file_for_the_same_date_is_refused(conn):
    load_snapshot(conn, SNAPSHOT, BENCHMARKS)
    tampered = replace(SNAPSHOT, sha256="0" * 64)
    with pytest.raises(UniverseError, match="refusing to replace"):
        load_snapshot(conn, tampered, BENCHMARKS)


def test_symbol_rename_keeps_the_instrument_id(conn):
    # Before the rename, ISIN INE758T01015 traded as ZOMATO.
    old_id = conn.execute(
        "INSERT INTO instrument (isin, symbol, name, asset_class) "
        "VALUES ('INE758T01015', 'ZOMATO', 'Zomato Ltd.', 'equity') RETURNING instrument_id"
    ).fetchone()[0]
    result = load_snapshot(conn, SNAPSHOT, BENCHMARKS)
    symbol, instrument_id = conn.execute(
        "SELECT symbol, instrument_id FROM instrument WHERE isin = 'INE758T01015'"
    ).fetchone()
    assert (symbol, instrument_id) == ("ETERNAL", old_id)
    assert result.instruments_updated == 1


def test_current_universe_view_lists_members_with_yfinance_tickers(conn):
    load_snapshot(conn, SNAPSHOT, BENCHMARKS)
    rows = conn.execute("SELECT symbol, yfinance_symbol FROM v_universe_current").fetchall()
    assert len(rows) == 50
    assert all(yf == f"{sym}.NS" for sym, yf in rows)
    benchmark_tickers = {
        r[0] for r in conn.execute(
            "SELECT v.vendor_symbol FROM vendor_symbol v JOIN instrument i USING (instrument_id) "
            "WHERE i.asset_class <> 'equity'")
    }
    assert benchmark_tickers == {"^NSEI", "NIFTYBEES.NS"}
