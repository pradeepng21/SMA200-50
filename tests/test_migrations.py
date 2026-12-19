from dataclasses import replace

import psycopg
import pytest

from trendpipe.migrate import MigrationError, discover, migrate, status

pytestmark = pytest.mark.db

EXPECTED_TABLES = {
    "instrument", "vendor_symbol", "universe_snapshot", "universe_snapshot_member",
    "index_membership", "trading_calendar", "ingestion_run", "ingestion_run_item",
    "dq_check_run", "dq_issue", "bar_daily_raw", "bar_daily_raw_revision",
    "corporate_action", "adjustment_factor", "bar_daily", "strategy_run", "signal",
    "target_weight", "portfolio_daily", "consumer_offset", "stream_bar", "stream_event",
    "order_intent", "risk_breach", "position", "schema_migrations",
    "stream_session", "outbox", "consumer_heartbeat",
}


def test_migration_files_are_numbered_without_gaps():
    versions = [m.version for m in discover()]
    assert versions == list(range(1, len(versions) + 1))


def test_fresh_database_migrates_and_second_run_is_a_no_op(empty_db):
    with psycopg.connect(empty_db, autocommit=True) as conn:
        first = migrate(conn)
        second = migrate(conn)
        assert [m.version for m in first] == [m.version for m in discover()]
        assert second == []
        assert all(s.state == "applied" for s in status(conn))
        tables = {
            r[0] for r in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_type = 'BASE TABLE'")
        }
    assert EXPECTED_TABLES <= tables


def test_bar_tables_are_hypertables_when_timescaledb_is_present(conn):
    if conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'timescaledb'").fetchone() is None:
        pytest.skip("timescaledb not installed on this server")
    rows = conn.execute(
        "SELECT hypertable_name FROM timescaledb_information.hypertables ORDER BY 1"
    ).fetchall()
    assert [r[0] for r in rows] == ["bar_daily", "bar_daily_raw"]


def test_editing_an_applied_migration_is_refused(migrated_db):
    edited = [replace(m, sql=m.sql + "\n-- edited") if m.version == 2 else m for m in discover()]
    with psycopg.connect(migrated_db, autocommit=True) as conn:
        with pytest.raises(MigrationError, match="0002_reference.sql was edited"):
            migrate(conn, edited)


def test_code_older_than_database_is_refused(migrated_db):
    with psycopg.connect(migrated_db, autocommit=True) as conn:
        with pytest.raises(MigrationError, match="does not know"):
            migrate(conn, discover()[:-1])


def test_failed_migration_leaves_nothing_behind(empty_db):
    migrations = discover()
    broken = migrations[:2] + [replace(migrations[2], sql="CREATE TABLE half_built (x int); SELECT 1/0;")]
    with psycopg.connect(empty_db, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.DivisionByZero):
            migrate(conn, broken)
        assert conn.execute("SELECT to_regclass('instrument')").fetchone()[0] is None
        assert conn.execute("SELECT to_regclass('half_built')").fetchone()[0] is None
