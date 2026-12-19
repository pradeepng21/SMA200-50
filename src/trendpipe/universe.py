"""Universe: the dated NIFTY 50 constituent snapshot and the instrument master.

The snapshot CSV is NSE's own file, committed next to a ``.meta.json`` recording where
and when it was downloaded and its sha256. Loading is idempotent: loading the same file
again changes nothing, and loading a different file under an existing date is an error.

Survivorship bias: the backtest applies today's list to the whole history. Indices add
stocks after they have grown and drop them after they have shrunk. Names that left after
a collapse (Yes Bank in 2020) are never held, while later additions (Eternal, Jio
Financial) are held years before they were members. Both effects flatter the backtest;
see docs/schema.md.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import psycopg

from trendpipe.config import Benchmark

log = logging.getLogger(__name__)

YFINANCE = "yfinance"
NSE_HEADER = ["Company Name", "Industry", "Symbol", "Series", "ISIN Code"]
_ISIN = re.compile(r"^[A-Z]{2}[A-Z0-9]{9}[0-9]$")


class UniverseError(ValueError):
    pass


@dataclass(frozen=True)
class Constituent:
    name: str
    industry: str
    symbol: str
    series: str
    isin: str

    @property
    def yfinance_symbol(self) -> str:
        return f"{self.symbol}.NS"


@dataclass(frozen=True)
class Snapshot:
    index_code: str
    as_of_date: date
    source_url: str
    sha256: str
    members: tuple[Constituent, ...]


@dataclass(frozen=True)
class LoadResult:
    universe_snapshot_id: int
    snapshot_created: bool
    instruments_inserted: int
    instruments_updated: int


def isin_is_valid(isin: str) -> bool:
    """Format plus ISO 6166 check digit: letters become 10..35, then a Luhn check."""
    if not _ISIN.fullmatch(isin):
        return False
    digits = "".join(str(int(ch, 36)) for ch in isin)
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2 == 1:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return total % 10 == 0


def read_snapshot(csv_path: Path, *, index_code: str, expected_members: int | None = None) -> Snapshot:
    """Parse and validate a constituent file. Raises UniverseError on any problem."""
    raw = csv_path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()

    meta_path = csv_path.with_suffix(".meta.json")
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise UniverseError(f"missing provenance file {meta_path}") from exc
    if meta.get("sha256") != digest:
        raise UniverseError(
            f"{csv_path.name} does not match the sha256 recorded when it was downloaded; "
            "the file was modified"
        )
    if meta.get("index_code") != index_code:
        raise UniverseError(f"{meta_path.name} is for index {meta.get('index_code')!r}, expected {index_code!r}")

    rows = [r for r in csv.reader(io.StringIO(raw.decode("utf-8-sig"))) if any(c.strip() for c in r)]
    if not rows or [c.strip() for c in rows[0]] != NSE_HEADER:
        raise UniverseError(f"unexpected header in {csv_path.name}: {rows[0] if rows else None}")

    members: list[Constituent] = []
    for line_no, row in enumerate(rows[1:], start=2):
        if len(row) != len(NSE_HEADER):
            raise UniverseError(f"{csv_path.name}:{line_no}: expected {len(NSE_HEADER)} columns, got {len(row)}")
        name, industry, symbol, series, isin = (c.strip() for c in row)
        if not symbol or not name:
            raise UniverseError(f"{csv_path.name}:{line_no}: empty symbol or name")
        if not isin_is_valid(isin):
            raise UniverseError(f"{csv_path.name}:{line_no}: invalid ISIN {isin!r} for {symbol}")
        members.append(Constituent(name, industry, symbol, series, isin))

    for field in ("symbol", "isin"):
        values = [getattr(m, field) for m in members]
        dupes = sorted({v for v in values if values.count(v) > 1})
        if dupes:
            raise UniverseError(f"duplicate {field}s in {csv_path.name}: {dupes}")
    if expected_members is not None and len(members) != expected_members:
        raise UniverseError(f"{csv_path.name} has {len(members)} members, expected {expected_members}")

    return Snapshot(
        index_code=index_code,
        as_of_date=date.fromisoformat(meta["as_of_date"]),
        source_url=meta["source_url"],
        sha256=digest,
        members=tuple(members),
    )


def load_snapshot(conn: psycopg.Connection, snapshot: Snapshot, benchmarks: list[Benchmark]) -> LoadResult:
    """Upsert the instruments, their yfinance tickers and the snapshot, all in one transaction."""
    inserted = updated = 0
    with conn.transaction():
        existing = conn.execute(
            "SELECT universe_snapshot_id, source_sha256 FROM universe_snapshot "
            "WHERE index_code = %s AND as_of_date = %s",
            (snapshot.index_code, snapshot.as_of_date),
        ).fetchone()
        if existing and existing[1] != snapshot.sha256:
            raise UniverseError(
                f"a different {snapshot.index_code} snapshot is already loaded for {snapshot.as_of_date} "
                f"(sha256 {existing[1][:12]}…); refusing to replace it"
            )

        member_ids: list[int] = []
        for m in snapshot.members:
            instrument_id, was_inserted, was_updated = _upsert_equity(conn, m)
            inserted += was_inserted
            updated += was_updated
            _upsert_vendor_symbol(conn, instrument_id, YFINANCE, m.yfinance_symbol)
            member_ids.append(instrument_id)

        for b in benchmarks:
            instrument_id, was_inserted, was_updated = _upsert_benchmark(conn, b)
            inserted += was_inserted
            updated += was_updated
            _upsert_vendor_symbol(conn, instrument_id, YFINANCE, b.yfinance)

        if existing:
            snapshot_id, created = existing[0], False
        else:
            row = conn.execute(
                "INSERT INTO universe_snapshot (index_code, as_of_date, source_url, source_sha256, member_count) "
                "VALUES (%s, %s, %s, %s, %s) RETURNING universe_snapshot_id",
                (snapshot.index_code, snapshot.as_of_date, snapshot.source_url, snapshot.sha256, len(member_ids)),
            ).fetchone()
            assert row is not None
            snapshot_id, created = row[0], True
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO universe_snapshot_member (universe_snapshot_id, instrument_id) VALUES (%s, %s)",
                    [(snapshot_id, i) for i in member_ids],
                )

    log.info(
        "universe loaded",
        extra={
            "index_code": snapshot.index_code,
            "as_of_date": snapshot.as_of_date.isoformat(),
            "members": len(snapshot.members),
            "snapshot_created": created,
            "instruments_inserted": inserted,
            "instruments_updated": updated,
        },
    )
    return LoadResult(snapshot_id, created, inserted, updated)


# The WHERE ... IS DISTINCT FROM clause skips no-op updates, so an unchanged re-load
# writes nothing and RETURNING reports nothing. xmax = 0 tells a fresh insert apart
# from an update.
_UPSERT_EQUITY = """
INSERT INTO instrument (isin, exchange, symbol, name, asset_class, series, industry)
VALUES (%(isin)s, 'NSE', %(symbol)s, %(name)s, 'equity', %(series)s, %(industry)s)
ON CONFLICT (isin) DO UPDATE
    SET symbol = EXCLUDED.symbol, name = EXCLUDED.name,
        series = EXCLUDED.series, industry = EXCLUDED.industry
    WHERE (instrument.symbol, instrument.name, instrument.series, instrument.industry)
          IS DISTINCT FROM (EXCLUDED.symbol, EXCLUDED.name, EXCLUDED.series, EXCLUDED.industry)
RETURNING instrument_id, (xmax = 0) AS inserted
"""

_UPSERT_BENCHMARK = """
INSERT INTO instrument (exchange, symbol, name, asset_class)
VALUES ('NSE', %(symbol)s, %(name)s, %(asset_class)s)
ON CONFLICT (exchange, symbol) DO UPDATE
    SET name = EXCLUDED.name, asset_class = EXCLUDED.asset_class
    WHERE (instrument.name, instrument.asset_class) IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.asset_class)
RETURNING instrument_id, (xmax = 0) AS inserted
"""


def _upsert_equity(conn: psycopg.Connection, m: Constituent) -> tuple[int, bool, bool]:
    row = conn.execute(
        _UPSERT_EQUITY,
        {"isin": m.isin, "symbol": m.symbol, "name": m.name, "series": m.series, "industry": m.industry},
    ).fetchone()
    if row is not None:
        if not row[1]:
            log.info("instrument changed", extra={"isin": m.isin, "symbol": m.symbol})
        return row[0], row[1], not row[1]
    found = conn.execute("SELECT instrument_id FROM instrument WHERE isin = %s", (m.isin,)).fetchone()
    assert found is not None
    return found[0], False, False


def _upsert_benchmark(conn: psycopg.Connection, b: Benchmark) -> tuple[int, bool, bool]:
    row = conn.execute(
        _UPSERT_BENCHMARK, {"symbol": b.symbol, "name": b.name, "asset_class": b.asset_class}
    ).fetchone()
    if row is not None:
        return row[0], row[1], not row[1]
    found = conn.execute(
        "SELECT instrument_id FROM instrument WHERE exchange = 'NSE' AND symbol = %s", (b.symbol,)
    ).fetchone()
    assert found is not None
    return found[0], False, False


def _upsert_vendor_symbol(conn: psycopg.Connection, instrument_id: int, vendor: str, vendor_symbol: str) -> None:
    conn.execute(
        "INSERT INTO vendor_symbol (vendor, instrument_id, vendor_symbol) VALUES (%s, %s, %s) "
        "ON CONFLICT (vendor, instrument_id) DO UPDATE SET vendor_symbol = EXCLUDED.vendor_symbol "
        "WHERE vendor_symbol.vendor_symbol IS DISTINCT FROM EXCLUDED.vendor_symbol",
        (vendor, instrument_id, vendor_symbol),
    )
