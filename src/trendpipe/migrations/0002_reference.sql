-- 0002: reference data. Instrument master, vendor tickers, universe and calendar.

-- Instrument master.
-- The surrogate key is used everywhere else because NSE symbols are not stable:
-- ZOMATO became ETERNAL, and TATAMOTORS became TMPV after its 2025 demerger while
-- keeping ISIN INE155A01022. The ISIN is the natural key for equities; indices have none.
CREATE TABLE instrument (
    instrument_id   INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    isin            TEXT,
    exchange        TEXT        NOT NULL DEFAULT 'NSE',
    symbol          TEXT        NOT NULL,        -- current exchange symbol
    name            TEXT        NOT NULL,
    asset_class     TEXT        NOT NULL,
    series          TEXT,                        -- NSE series, e.g. EQ
    industry        TEXT,
    currency        CHAR(3)     NOT NULL DEFAULT 'INR',
    listing_date    DATE,
    delisting_date  DATE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT instrument_isin_uq      UNIQUE (isin),
    CONSTRAINT instrument_symbol_uq    UNIQUE (exchange, symbol),
    CONSTRAINT instrument_asset_class  CHECK (asset_class IN ('equity', 'index', 'etf')),
    CONSTRAINT instrument_isin_format  CHECK (isin IS NULL OR isin ~ '^[A-Z]{2}[A-Z0-9]{9}[0-9]$'),
    CONSTRAINT instrument_equity_isin  CHECK (asset_class <> 'equity' OR isin IS NOT NULL),
    CONSTRAINT instrument_listing_order CHECK (
        delisting_date IS NULL OR listing_date IS NULL OR delisting_date >= listing_date)
);

CREATE TRIGGER instrument_updated_at BEFORE UPDATE ON instrument
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- How each data vendor names an instrument (yfinance 'M&M.NS', '^NSEI', a Kite token...).
-- Kept apart from the master so that adding a vendor never touches instrument.
CREATE TABLE vendor_symbol (
    vendor          TEXT    NOT NULL,
    instrument_id   INTEGER NOT NULL REFERENCES instrument (instrument_id),
    vendor_symbol   TEXT    NOT NULL,
    PRIMARY KEY (vendor, instrument_id),
    CONSTRAINT vendor_symbol_uq UNIQUE (vendor, vendor_symbol)
);

-- A dated index-constituent file exactly as downloaded: "the list and date you used".
-- The sha256 makes reloading the same file a no-op, and makes loading a different
-- file under the same date an error instead of a silent replacement.
CREATE TABLE universe_snapshot (
    universe_snapshot_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    index_code      TEXT        NOT NULL,
    as_of_date      DATE        NOT NULL,
    source_url      TEXT        NOT NULL,
    source_sha256   TEXT        NOT NULL,
    member_count    INTEGER     NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT universe_snapshot_uq UNIQUE (index_code, as_of_date),
    CONSTRAINT universe_snapshot_sha CHECK (source_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE TABLE universe_snapshot_member (
    universe_snapshot_id INTEGER NOT NULL REFERENCES universe_snapshot (universe_snapshot_id) ON DELETE CASCADE,
    instrument_id        INTEGER NOT NULL REFERENCES instrument (instrument_id),
    PRIMARY KEY (universe_snapshot_id, instrument_id)
);

-- Point-in-time index membership (the bonus). Intervals are half-open [valid_from, valid_to),
-- and the exclusion constraint makes overlapping intervals for one stock impossible.
-- "Members of NIFTY50 on day d" is answered by the GiST index behind that constraint.
CREATE TABLE index_membership (
    index_code      TEXT    NOT NULL,
    instrument_id   INTEGER NOT NULL REFERENCES instrument (instrument_id),
    valid_from      DATE    NOT NULL,
    valid_to        DATE,                       -- exclusive; NULL means still a member
    source          TEXT    NOT NULL,
    PRIMARY KEY (index_code, instrument_id, valid_from),
    CONSTRAINT index_membership_range CHECK (valid_to IS NULL OR valid_to > valid_from),
    CONSTRAINT index_membership_no_overlap EXCLUDE USING gist (
        index_code    WITH =,
        instrument_id WITH =,
        daterange(valid_from, valid_to, '[)') WITH &&)
);

-- Exchange calendar, one row per calendar day, weekends included, so that a missing
-- row is itself detectable. Gap checks expect a bar on every 'regular' session;
-- 'special' sessions (Muhurat trading, Saturday budget sessions) are optional.
CREATE TABLE trading_calendar (
    exchange        TEXT    NOT NULL,
    cal_date        DATE    NOT NULL,
    session         TEXT    NOT NULL,
    is_trading_day  BOOLEAN GENERATED ALWAYS AS (session IN ('regular', 'special')) STORED,
    description     TEXT,
    source          TEXT    NOT NULL,
    PRIMARY KEY (exchange, cal_date),
    CONSTRAINT trading_calendar_session CHECK (session IN ('regular', 'special', 'holiday', 'weekend'))
);

CREATE INDEX trading_calendar_sessions ON trading_calendar (exchange, cal_date) WHERE is_trading_day;
