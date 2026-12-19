"""Shared fixtures.

Database tests need a PostgreSQL server; TEST_DATABASE_URL (environment or .env) names
it. Its database is dropped and recreated for each session, so never point it at real
data. Without a server, DB tests are skipped, unless REQUIRE_DB=1 is set (CI sets it),
in which case they fail.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from pydantic_settings import BaseSettings, SettingsConfigDict

from trendpipe.migrate import migrate


class _TestSettings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    test_database_url: str | None = None


def _unavailable(reason: str) -> None:
    if os.environ.get("REQUIRE_DB") == "1":
        pytest.fail(f"database required but unavailable: {reason}")
    pytest.skip(f"database unavailable: {reason}")


@pytest.fixture(scope="session")
def server_url() -> str:
    url = _TestSettings().test_database_url
    if not url:
        _unavailable("TEST_DATABASE_URL is not set")
    assert url is not None
    return url


def _with_dbname(url: str, dbname: str) -> str:
    params = conninfo_to_dict(url)
    params["dbname"] = dbname
    return make_conninfo(**params)


def _create_database(server_url: str, dbname: str) -> str:
    try:
        admin = psycopg.connect(_with_dbname(server_url, "postgres"), autocommit=True, connect_timeout=5)
    except psycopg.OperationalError as exc:
        _unavailable(str(exc).strip())
    with admin:
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(dbname)))
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
    return _with_dbname(server_url, dbname)


def _drop_database(server_url: str, dbname: str) -> None:
    with psycopg.connect(_with_dbname(server_url, "postgres"), autocommit=True) as admin:
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(dbname)))


@pytest.fixture(scope="session")
def migrated_db(server_url: str) -> Iterator[str]:
    """One migrated database shared by the session; tests roll their writes back."""
    dbname = conninfo_to_dict(server_url).get("dbname") or "trendpipe_test"
    url = _create_database(server_url, str(dbname))
    with psycopg.connect(url, autocommit=True) as conn:
        migrate(conn)
    yield url
    _drop_database(server_url, str(dbname))


@pytest.fixture
def empty_db(server_url: str) -> Iterator[str]:
    """A brand-new database with no schema, for testing migrations from scratch."""
    base = conninfo_to_dict(server_url).get("dbname") or "trendpipe_test"
    dbname = f"{base}_{uuid.uuid4().hex[:8]}"
    url = _create_database(server_url, dbname)
    yield url
    _drop_database(server_url, dbname)


@pytest.fixture
def conn(migrated_db: str) -> Iterator[psycopg.Connection]:
    """A connection inside an outer transaction that is always rolled back.

    The outer block must be explicit. With a bare non-autocommit connection, the first
    ``conn.transaction()`` in the code under test would open the top-level transaction
    and commit it, leaking data into later tests. Here those blocks become savepoints.
    """
    with psycopg.connect(migrated_db, autocommit=True) as connection:
        with connection.transaction(force_rollback=True):
            yield connection
