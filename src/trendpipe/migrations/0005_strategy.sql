-- 0005: strategy runs and their outputs.
--
-- Every output row carries run_id, and the run row records the config, its hash,
-- the code version and the data watermark it read. Any signal, weight or P&L number
-- traces back to the parameters, code and data that produced it.

CREATE TABLE strategy_run (
    run_id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    run_type             TEXT        NOT NULL,
    strategy             TEXT        NOT NULL,
    config               JSONB       NOT NULL,
    config_hash          TEXT        NOT NULL,
    code_version         TEXT        NOT NULL,
    universe_snapshot_id INTEGER     REFERENCES universe_snapshot (universe_snapshot_id),
    data_watermark       JSONB       NOT NULL DEFAULT '{}',   -- e.g. last ingestion run and bar date read
    start_date           DATE,
    end_date             DATE,
    status               TEXT        NOT NULL DEFAULT 'running',
    started_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at          TIMESTAMPTZ,
    metrics              JSONB       NOT NULL DEFAULT '{}',   -- runtime, peak memory, CAGR, Sharpe...
    error                TEXT,
    CONSTRAINT strategy_run_type   CHECK (run_type IN ('backtest', 'incremental', 'live_sim')),
    CONSTRAINT strategy_run_status CHECK (status IN ('running', 'succeeded', 'failed')),
    CONSTRAINT strategy_run_finish CHECK ((status = 'running') = (finished_at IS NULL)),
    CONSTRAINT strategy_run_hash   CHECK (config_hash ~ '^[0-9a-f]{64}$')
);

-- "Latest successful backtest of this strategy" and "every run with this config".
CREATE INDEX strategy_run_latest ON strategy_run (strategy, run_type, finished_at DESC) WHERE status = 'succeeded';
CREATE INDEX strategy_run_config ON strategy_run (config_hash);

-- Signal at the close of trade_date, for every universe member, flat ones included,
-- so that "why was X flat on day t" is answered from the row itself (n_bars < 200,
-- sma_fast <= sma_slow, ...).
CREATE TABLE signal (
    run_id        UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    trade_date    DATE             NOT NULL,
    instrument_id INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    n_bars        INTEGER          NOT NULL,       -- valid bars up to and including trade_date
    sma_fast      DOUBLE PRECISION,                -- NULL until enough history
    sma_slow      DOUBLE PRECISION,
    signal        SMALLINT         NOT NULL,
    PRIMARY KEY (run_id, trade_date, instrument_id),
    CONSTRAINT signal_value CHECK (signal IN (0, 1)),
    CONSTRAINT signal_needs_history CHECK (signal = 0 OR (sma_fast IS NOT NULL AND sma_slow IS NOT NULL))
);

-- Target weights decided at the close of trade_date and traded at the next session's
-- open. Only names with a non-zero target get a row; an absent name means 0.
CREATE TABLE target_weight (
    run_id        UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    trade_date    DATE             NOT NULL,
    instrument_id INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    vol_20d       DOUBLE PRECISION NOT NULL,       -- sigma of daily log returns
    raw_weight    DOUBLE PRECISION NOT NULL,       -- (1/sigma) / sum(1/sigma), before the cap
    target_weight DOUBLE PRECISION NOT NULL,       -- after the per-name cap
    PRIMARY KEY (run_id, trade_date, instrument_id),
    CONSTRAINT target_weight_vol    CHECK (vol_20d > 0),
    CONSTRAINT target_weight_raw    CHECK (raw_weight > 0 AND raw_weight <= 1),
    CONSTRAINT target_weight_capped CHECK (target_weight > 0 AND target_weight <= raw_weight)
);

-- Daily portfolio P&L, gross and net of costs. Exact timing conventions are fixed by
-- the engine and documented in DESIGN.md.
CREATE TABLE portfolio_daily (
    run_id           UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    trade_date       DATE             NOT NULL,
    gross_return     DOUBLE PRECISION NOT NULL,
    cost_return      DOUBLE PRECISION NOT NULL,    -- costs as a fraction of NAV
    net_return       DOUBLE PRECISION NOT NULL,
    turnover         DOUBLE PRECISION NOT NULL,    -- sum of |weight change| traded that day
    gross_exposure   DOUBLE PRECISION NOT NULL,
    cash_weight      DOUBLE PRECISION NOT NULL,
    n_long           INTEGER          NOT NULL,
    nav_gross        DOUBLE PRECISION NOT NULL,
    nav_net          DOUBLE PRECISION NOT NULL,
    benchmark_return DOUBLE PRECISION,
    PRIMARY KEY (run_id, trade_date),
    CONSTRAINT portfolio_daily_cost     CHECK (cost_return >= 0),
    CONSTRAINT portfolio_daily_turnover CHECK (turnover >= 0),
    CONSTRAINT portfolio_daily_exposure CHECK (gross_exposure >= 0 AND cash_weight >= 0)
);
