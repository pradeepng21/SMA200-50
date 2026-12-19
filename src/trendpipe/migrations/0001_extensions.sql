-- 0001: extensions and shared helpers.
--
-- TimescaleDB is optional. The schema also runs on plain PostgreSQL 15+; then the
-- hypertable conversion in 0004 is skipped and ordinary indexes are used instead.

CREATE EXTENSION IF NOT EXISTS btree_gist;  -- exclusion constraint on membership date ranges (0002)

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb') THEN
        CREATE EXTENSION IF NOT EXISTS timescaledb;
    ELSE
        RAISE NOTICE 'timescaledb is not available; market data stays in plain tables';
    END IF;
END
$$;

-- Keeps updated_at honest without relying on every writer to set it.
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END
$$;
