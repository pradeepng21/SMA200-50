import hashlib
import json
import shutil
from datetime import date
from pathlib import Path

import pytest

from trendpipe.universe import UniverseError, isin_is_valid, read_snapshot

SNAPSHOT = Path(__file__).resolve().parents[1] / "data" / "universe" / "nifty50_2026-12-15.csv"


def test_committed_snapshot_is_valid():
    snap = read_snapshot(SNAPSHOT, index_code="NIFTY50", expected_members=50)
    assert snap.as_of_date == date(2026, 12, 15)
    assert len(snap.members) == 50
    symbols = {m.symbol for m in snap.members}
    assert {"RELIANCE", "HDFCBANK", "M&M", "BAJAJ-AUTO", "ETERNAL", "TMPV"} <= symbols
    assert all(m.series == "EQ" for m in snap.members)


def test_yfinance_tickers_get_the_nse_suffix():
    snap = read_snapshot(SNAPSHOT, index_code="NIFTY50")
    by_symbol = {m.symbol: m for m in snap.members}
    assert by_symbol["M&M"].yfinance_symbol == "M&M.NS"
    assert by_symbol["RELIANCE"].yfinance_symbol == "RELIANCE.NS"


@pytest.mark.parametrize("isin", ["INE002A01018", "INE040A01034", "INE155A01022", "US0378331005"])
def test_real_isins_pass_the_check_digit(isin):
    assert isin_is_valid(isin)


@pytest.mark.parametrize("isin", ["INE002A01019", "INE002A0101", "ine002a01018", "INE002A0101X"])
def test_bad_isins_fail(isin):
    assert not isin_is_valid(isin)


def _copy_snapshot(tmp_path: Path) -> Path:
    csv_path = tmp_path / SNAPSHOT.name
    shutil.copy(SNAPSHOT, csv_path)
    shutil.copy(SNAPSHOT.with_suffix(".meta.json"), csv_path.with_suffix(".meta.json"))
    return csv_path


def test_modified_file_fails_the_checksum(tmp_path):
    csv_path = _copy_snapshot(tmp_path)
    csv_path.write_bytes(csv_path.read_bytes().replace(b"RELIANCE", b"RELIANC3"))
    with pytest.raises(UniverseError, match="sha256"):
        read_snapshot(csv_path, index_code="NIFTY50")


def test_wrong_member_count_is_rejected():
    with pytest.raises(UniverseError, match="expected 49"):
        read_snapshot(SNAPSHOT, index_code="NIFTY50", expected_members=49)


def test_duplicate_symbols_are_rejected(tmp_path):
    csv_path = _copy_snapshot(tmp_path)
    lines = csv_path.read_bytes().splitlines(keepends=True)
    csv_path.write_bytes(b"".join(lines + [lines[1]]))
    meta = json.loads(csv_path.with_suffix(".meta.json").read_text())
    meta["sha256"] = hashlib.sha256(csv_path.read_bytes()).hexdigest()
    csv_path.with_suffix(".meta.json").write_text(json.dumps(meta))
    with pytest.raises(UniverseError, match="duplicate symbols"):
        read_snapshot(csv_path, index_code="NIFTY50")
