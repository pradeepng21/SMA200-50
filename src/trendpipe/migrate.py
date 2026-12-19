"""Schema migrations: ordered SQL files, applied once, checked on every run.

Rules this runner enforces:

* Files are named ``NNNN_description.sql`` and applied in version order.
* All pending migrations apply in one transaction: the schema moves forward completely or
  not at all. (PostgreSQL DDL is transactional, so a failure leaves nothing half-built.)
* An advisory lock serialises concurrent runners, e.g. several containers starting at once.
* The checksum of every applied file is recorded. Editing an applied file is an error;
  change the schema with a new migration instead.
* A database that has migrations this code doesn't know means the code is older than the
  database, and the runner refuses to run.
"""

from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import dataclass
from datetime import datetime
from importlib import resources

import psycopg

log = logging.getLogger(__name__)

_FILENAME = re.compile(r"^(?P<version>\d{4})_(?P<name>[a-z0-9_]+)\.sql$")
_LOCK_ID = int.from_bytes(hashlib.sha256(b"trendpipe.migrate").digest()[:8], "big", signed=True)

_BOOKKEEPING = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER     PRIMARY KEY,
    name       TEXT        NOT NULL,
    checksum   TEXT        NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    sql: str

    @property
    def filename(self) -> str:
        return f"{self.version:04d}_{self.name}.sql"

    @property
    def checksum(self) -> str:
        # Normalise line endings so a Windows checkout gets the same checksum as Linux.
        return hashlib.sha256(self.sql.replace("\r\n", "\n").encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class MigrationStatus:
    version: int
    name: str
    applied_at: datetime | None

    @property
    def state(self) -> str:
        return "applied" if self.applied_at else "pending"


def discover() -> list[Migration]:
    """Load the SQL files shipped inside the package, in version order."""
    found: list[Migration] = []
    for entry in (resources.files("trendpipe") / "migrations").iterdir():
        match = _FILENAME.match(entry.name)
        if match is None:
            if entry.name.endswith(".sql"):
                raise MigrationError(f"badly named migration file: {entry.name}")
            continue
        found.append(Migration(int(match["version"]), match["name"], entry.read_text(encoding="utf-8")))
    found.sort(key=lambda m: m.version)
    versions = [m.version for m in found]
    if len(set(versions)) != len(versions):
        raise MigrationError(f"duplicate migration versions: {versions}")
    return found


def migrate(conn: psycopg.Connection, migrations: list[Migration] | None = None) -> list[Migration]:
    """Apply every pending migration. Returns the ones applied (empty if already current)."""
    migrations = discover() if migrations is None else migrations
    newly_applied: list[Migration] = []
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (_LOCK_ID,))
        conn.execute(_BOOKKEEPING)
        applied = {
            version: checksum
            for version, checksum in conn.execute("SELECT version, checksum FROM schema_migrations")
        }

        unknown = sorted(set(applied) - {m.version for m in migrations})
        if unknown:
            raise MigrationError(
                f"database has migrations {unknown} that this code does not know; "
                "the code is older than the database"
            )

        for m in migrations:
            if m.version in applied:
                if applied[m.version] != m.checksum:
                    raise MigrationError(
                        f"{m.filename} was edited after it was applied "
                        "(checksum mismatch); add a new migration instead"
                    )
                continue
            log.info("applying migration", extra={"migration": m.filename})
            conn.execute(m.sql)  # type: ignore[arg-type]  # trusted file shipped with the package; no parameters
            conn.execute(
                "INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)",
                (m.version, m.name, m.checksum),
            )
            newly_applied.append(m)
    return newly_applied


def status(conn: psycopg.Connection) -> list[MigrationStatus]:
    applied: dict[int, datetime] = {}
    exists = conn.execute("SELECT to_regclass('schema_migrations') IS NOT NULL").fetchone()
    if exists and exists[0]:
        applied = dict(conn.execute("SELECT version, applied_at FROM schema_migrations"))
    return [MigrationStatus(m.version, m.name, applied.get(m.version)) for m in discover()]
