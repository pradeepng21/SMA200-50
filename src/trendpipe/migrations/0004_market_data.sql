-- 0004: market data in two layers.
--
--   bar_daily_raw  verbatim vendor rows, never edited in place, accepts bad data
--   bar_daily      cleaned and adjusted, derived from raw + adjustment factors,
--                  excludes quarantined rows, and enforces price invariants with CHECKs
--
-- Prices are DOUBLE PRECISION. Vendors deliver floats, the engine computes in float64,
-- and NUMERIC would only add conversion cost and a false sense of exactness. Money that
-- gets reconciled with a broker (fills, cash) would use NUMERIC.

-- Raw layer. No price CHECKs on purpose: a bad row must be stored so it can be
-- quarantined and reported, not bounced at insert and lost.
-- PK order (instrument_id, source, trade_date) answers the incremental loader's
-- question, "last stored date for this instrument from this vendor", with one
-- backward index probe.
CREATE TABLE bar_daily_raw (
    instrument_id    INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    source           TEXT             NOT NULL,
    trade_date       DATE             NOT NULL,
    open             DOUBLE PRECISION,
    high             DOUBLE PRECISION,
    low              DOUBLE PRECISION,
    close            DOUBLE PRECISION,
    vendor_adj_close DOUBLE PRECISION,           -- the vendor's own adjusted close, kept for reconciliation
    volume           BIGINT,
    ingestion_run_id BIGINT           NOT NULL REFERENCES ingestion_run (ingestion_run_id),
    ingested_at      TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_id, source, trade_date)
);

CREATE INDEX bar_daily_raw_date ON bar_daily_raw (trade_date);
CREATE INDEX bar_daily_raw_run  ON bar_daily_raw (ingestion_run_id);

-- Loads are insert-only (ON CONFLICT DO NOTHING). When a vendor restates history,
-- for example back-adjusting after a split, the deliberate refresh path moves the
-- superseded row here before replacing it. The raw layer is never silently overwritten.
CREATE TABLE bar_daily_raw_revision (
    instrument_id       INTEGER          NOT NULL,
    source              TEXT             NOT NULL,
    trade_date          DATE             NOT NULL,
    superseded_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    superseded_by_run_id BIGINT          NOT NULL REFERENCES ingestion_run (ingestion_run_id),
    open                DOUBLE PRECISION,
    high                DOUBLE PRECISION,
    low                 DOUBLE PRECISION,
    close               DOUBLE PRECISION,
    vendor_adj_close    DOUBLE PRECISION,
    volume              BIGINT,
    ingestion_run_id    BIGINT           NOT NULL,   -- the run that originally inserted it
    ingested_at         TIMESTAMPTZ      NOT NULL,
    PRIMARY KEY (instrument_id, source, trade_date, superseded_at)
);

-- Corporate actions as reported by a source.
-- split_ratio is new shares per old share: a 1:2 split or a 1:1 bonus are both 2.0.
CREATE TABLE corporate_action (
    corporate_action_id BIGINT           GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id       INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    ex_date             DATE             NOT NULL,
    action_type         TEXT             NOT NULL,
    split_ratio         DOUBLE PRECISION,
    cash_amount         DOUBLE PRECISION,           -- per share, in instrument currency
    source              TEXT             NOT NULL,
    ingestion_run_id    BIGINT           REFERENCES ingestion_run (ingestion_run_id),
    created_at          TIMESTAMPTZ      NOT NULL DEFAULT now(),
    CONSTRAINT corporate_action_uq        UNIQUE (instrument_id, ex_date, action_type, source),
    CONSTRAINT corporate_action_type      CHECK (action_type IN ('split', 'bonus', 'dividend', 'rights', 'demerger', 'other')),
    CONSTRAINT corporate_action_ratio     CHECK (split_ratio IS NULL OR split_ratio > 0),
    CONSTRAINT corporate_action_cash      CHECK (cash_amount IS NULL OR cash_amount >= 0),
    CONSTRAINT corporate_action_split_has_ratio
        CHECK (action_type NOT IN ('split', 'bonus') OR split_ratio IS NOT NULL),
    CONSTRAINT corporate_action_dividend_has_cash
        CHECK (action_type <> 'dividend' OR cash_amount IS NOT NULL)
);

CREATE INDEX corporate_action_instrument ON corporate_action (instrument_id, ex_date);

-- Price multipliers derived from corporate actions, one row per instrument and ex-date
-- (a split and a dividend on the same day compound into one row).
--   adjusted_price(t) = raw_price(t) * product of price_factor over every ex_date > t
-- split_factor = 1 / split_ratio; dividend_factor = 1 - dividend / close the day before ex.
CREATE TABLE adjustment_factor (
    instrument_id        INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    ex_date              DATE             NOT NULL,
    split_factor         DOUBLE PRECISION NOT NULL DEFAULT 1,
    dividend_factor      DOUBLE PRECISION NOT NULL DEFAULT 1,
    price_factor         DOUBLE PRECISION GENERATED ALWAYS AS (split_factor * dividend_factor) STORED,
    corporate_action_ids BIGINT[]         NOT NULL,
    computed_at          TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_id, ex_date),
    CONSTRAINT adjustment_factor_split    CHECK (split_factor > 0),
    CONSTRAINT adjustment_factor_dividend CHECK (dividend_factor > 0 AND dividend_factor <= 1)
);

-- Clean layer: one validated bar per instrument and day, plus the cumulative factor.
-- Adjusted prices are generated columns, so they cannot drift from raw * factor.
-- The CHECKs repeat the hard DQ rules as a last line of defence: if a bug in the
-- Python checks let a bad row through, the insert fails loudly.
CREATE TABLE bar_daily (
    instrument_id        INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    trade_date           DATE             NOT NULL,
    open                 DOUBLE PRECISION NOT NULL,
    high                 DOUBLE PRECISION NOT NULL,
    low                  DOUBLE PRECISION NOT NULL,
    close                DOUBLE PRECISION NOT NULL,
    volume               BIGINT,
    adj_factor           DOUBLE PRECISION NOT NULL DEFAULT 1,
    adj_open             DOUBLE PRECISION GENERATED ALWAYS AS (open  * adj_factor) STORED,
    adj_high             DOUBLE PRECISION GENERATED ALWAYS AS (high  * adj_factor) STORED,
    adj_low              DOUBLE PRECISION GENERATED ALWAYS AS (low   * adj_factor) STORED,
    adj_close            DOUBLE PRECISION GENERATED ALWAYS AS (close * adj_factor) STORED,
    source               TEXT             NOT NULL,
    raw_ingestion_run_id BIGINT           NOT NULL REFERENCES ingestion_run (ingestion_run_id),
    built_by_run_id      BIGINT           NOT NULL REFERENCES ingestion_run (ingestion_run_id),
    built_at             TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (instrument_id, trade_date),
    CONSTRAINT bar_daily_positive CHECK (low > 0),
    CONSTRAINT bar_daily_ohlc     CHECK (low <= LEAST(open, close) AND GREATEST(open, close) <= high),
    CONSTRAINT bar_daily_volume   CHECK (volume IS NULL OR volume >= 0),
    CONSTRAINT bar_daily_factor   CHECK (adj_factor > 0)
);

CREATE INDEX bar_daily_date ON bar_daily (trade_date);

-- With TimescaleDB, both bar tables become hypertables partitioned by trade_date in
-- one-year chunks. At 50 names that is about 12k rows per chunk: small, but it enables
-- chunk exclusion on date ranges and native compression of old years. The same layout
-- carries 1-minute bars by shrinking the interval to about a day.
-- default indexes are off because the indexes above are declared explicitly, so the
-- schema is identical with and without TimescaleDB.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') THEN
        PERFORM create_hypertable('bar_daily_raw', 'trade_date',
                                  chunk_time_interval    => INTERVAL '1 year',
                                  create_default_indexes => FALSE);
        PERFORM create_hypertable('bar_daily', 'trade_date',
                                  chunk_time_interval    => INTERVAL '1 year',
                                  create_default_indexes => FALSE);
    END IF;
END
$$;

-- Per-instrument coverage of the raw layer. Used by the incremental loader and /health.
CREATE VIEW v_raw_coverage AS
SELECT instrument_id,
       source,
       min(trade_date) AS first_date,
       max(trade_date) AS last_date,
       count(*)        AS n_bars
FROM bar_daily_raw
GROUP BY instrument_id, source;

-- Members of the most recent snapshot of each index, with their yfinance tickers.
CREATE VIEW v_universe_current AS
SELECT s.index_code,
       s.as_of_date,
       i.instrument_id,
       i.symbol,
       i.isin,
       i.name,
       v.vendor_symbol AS yfinance_symbol
FROM universe_snapshot s
JOIN universe_snapshot_member m USING (universe_snapshot_id)
JOIN instrument i USING (instrument_id)
LEFT JOIN vendor_symbol v ON v.instrument_id = i.instrument_id AND v.vendor = 'yfinance'
WHERE s.as_of_date = (SELECT max(as_of_date) FROM universe_snapshot s2 WHERE s2.index_code = s.index_code);

-- Open data-quality problems, newest first. The /health endpoint reads this.
CREATE VIEW v_dq_open AS
SELECT d.dq_issue_id, d.check_name, d.severity, d.quarantined, i.symbol, d.trade_date,
       d.source, d.message, d.observed, d.occurrences, d.first_seen_at, d.last_seen_at
FROM dq_issue d
JOIN instrument i USING (instrument_id)
WHERE d.status = 'open'
ORDER BY d.last_seen_at DESC;
