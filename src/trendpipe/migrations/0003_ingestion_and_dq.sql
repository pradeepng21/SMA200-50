-- 0003: ingestion run log and data-quality records.

-- One row per execution of an ingestion job. Every raw row points back to the run
-- that inserted it, so "where did this number come from" always has an answer.
CREATE TABLE ingestion_run (
    ingestion_run_id  BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job               TEXT        NOT NULL,          -- bars_daily, corporate_actions, calendar
    source            TEXT        NOT NULL,          -- yfinance, nse_csv, ...
    mode              TEXT        NOT NULL,
    status            TEXT        NOT NULL DEFAULT 'running',
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,
    requested_start   DATE,
    requested_end     DATE,
    symbols_requested INTEGER     NOT NULL DEFAULT 0,
    symbols_failed    INTEGER     NOT NULL DEFAULT 0,
    rows_fetched      INTEGER     NOT NULL DEFAULT 0,
    rows_inserted     INTEGER     NOT NULL DEFAULT 0,
    rows_unchanged    INTEGER     NOT NULL DEFAULT 0,  -- already stored: an idempotent re-run
    rows_quarantined  INTEGER     NOT NULL DEFAULT 0,
    code_version      TEXT        NOT NULL,
    config_hash       TEXT        NOT NULL,
    host              TEXT,
    params            JSONB       NOT NULL DEFAULT '{}',
    error             TEXT,
    CONSTRAINT ingestion_run_mode   CHECK (mode IN ('backfill', 'incremental', 'manual')),
    CONSTRAINT ingestion_run_status CHECK (status IN ('running', 'succeeded', 'partial', 'failed')),
    CONSTRAINT ingestion_run_finish CHECK ((status = 'running') = (finished_at IS NULL)),
    CONSTRAINT ingestion_run_window CHECK (
        requested_start IS NULL OR requested_end IS NULL OR requested_end >= requested_start)
);

CREATE INDEX ingestion_run_recent ON ingestion_run (job, started_at DESC);
-- Two loaders racing on the same job is a bug; the database refuses the second one.
-- (The loader also holds an advisory lock, and marks a 'running' row left behind by a
-- crashed process as failed before it starts.)
CREATE UNIQUE INDEX ingestion_run_one_running ON ingestion_run (job) WHERE status = 'running';

-- Per-instrument outcome inside a run: retries, partial failures and what was fetched.
CREATE TABLE ingestion_run_item (
    ingestion_run_id BIGINT   NOT NULL REFERENCES ingestion_run (ingestion_run_id) ON DELETE CASCADE,
    instrument_id    INTEGER  NOT NULL REFERENCES instrument (instrument_id),
    status           TEXT     NOT NULL,
    fetch_start      DATE,
    fetch_end        DATE,
    attempts         SMALLINT NOT NULL DEFAULT 0,
    rows_fetched     INTEGER  NOT NULL DEFAULT 0,
    rows_inserted    INTEGER  NOT NULL DEFAULT 0,
    rows_quarantined INTEGER  NOT NULL DEFAULT 0,
    error            TEXT,
    PRIMARY KEY (ingestion_run_id, instrument_id),
    CONSTRAINT ingestion_run_item_status CHECK (status IN ('succeeded', 'up_to_date', 'failed'))
);

-- Every check runs on every load and leaves a row here, including when nothing failed.
-- That is the evidence that the checks ran.
CREATE TABLE dq_check_run (
    ingestion_run_id BIGINT  NOT NULL REFERENCES ingestion_run (ingestion_run_id) ON DELETE CASCADE,
    check_name       TEXT    NOT NULL,
    rows_checked     INTEGER NOT NULL,
    rows_failed      INTEGER NOT NULL,
    PRIMARY KEY (ingestion_run_id, check_name),
    CONSTRAINT dq_check_run_counts CHECK (rows_failed BETWEEN 0 AND rows_checked)
);

-- One row per problem found, keyed by (check, instrument, date, source), so a re-run
-- that finds the same problem bumps last_seen and occurrences instead of adding a row.
--
-- quarantined = true keeps the row out of the clean layer while status = 'open'.
-- 'accepted' is a human decision that the data is real (a genuine 20% crash, say);
-- 'resolved' means the data itself was fixed, e.g. a gap later filled by the vendor.
-- observed holds the offending values. In-batch duplicates never reach the raw table,
-- because of its primary key, so this column is the only record of what was rejected.
CREATE TABLE dq_issue (
    dq_issue_id       BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    check_name        TEXT        NOT NULL,
    severity          TEXT        NOT NULL,
    instrument_id     INTEGER     NOT NULL REFERENCES instrument (instrument_id),
    trade_date        DATE        NOT NULL,
    source            TEXT        NOT NULL,
    quarantined       BOOLEAN     NOT NULL,
    message           TEXT        NOT NULL,
    observed          JSONB       NOT NULL DEFAULT '{}',
    first_seen_run_id BIGINT      NOT NULL REFERENCES ingestion_run (ingestion_run_id),
    last_seen_run_id  BIGINT      NOT NULL REFERENCES ingestion_run (ingestion_run_id),
    first_seen_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    occurrences       INTEGER     NOT NULL DEFAULT 1,
    status            TEXT        NOT NULL DEFAULT 'open',
    resolved_at       TIMESTAMPTZ,
    resolution_note   TEXT,
    CONSTRAINT dq_issue_key       UNIQUE (check_name, instrument_id, trade_date, source),
    CONSTRAINT dq_issue_severity  CHECK (severity IN ('warn', 'error')),
    CONSTRAINT dq_issue_status    CHECK (status IN ('open', 'accepted', 'resolved')),
    CONSTRAINT dq_issue_resolved  CHECK ((status = 'open') = (resolved_at IS NULL)),
    CONSTRAINT dq_issue_quarantine_is_error CHECK (NOT quarantined OR severity = 'error')
);

-- The clean-layer build asks "is this (instrument, date) quarantined right now?".
CREATE INDEX dq_issue_active_quarantine ON dq_issue (instrument_id, trade_date)
    WHERE status = 'open' AND quarantined;
CREATE INDEX dq_issue_last_run ON dq_issue (last_seen_run_id);
