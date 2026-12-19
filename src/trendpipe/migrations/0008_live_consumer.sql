-- 0008: what the live consumer needs beyond 0006.

-- A live run is a batch-seeded run that a consumer group then extends from the stream.
ALTER TABLE strategy_run
    ADD COLUMN consumer_group TEXT,
    ADD COLUMN live_start     DATE;

ALTER TABLE strategy_run ADD CONSTRAINT strategy_run_live CHECK (
    (run_type = 'live_sim') = (consumer_group IS NOT NULL AND live_start IS NOT NULL));

-- One live run per consumer group at a time: a restarted consumer finds its run, and two
-- consumers cannot both believe they own one.
CREATE UNIQUE INDEX strategy_run_one_live_per_group ON strategy_run (consumer_group)
    WHERE run_type = 'live_sim' AND status = 'running';

-- The engine trades at the open, so it needs the adjusted open as well.
ALTER TABLE stream_bar ADD COLUMN adj_open DOUBLE PRECISION NOT NULL;

-- Every session the consumer closed, with or without data. The primary key makes applying
-- a session twice impossible. This is also "the last processed bar" for /health.
CREATE TABLE stream_session (
    run_id       UUID        NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    trade_date   DATE        NOT NULL,
    status       TEXT        NOT NULL,
    bars         INTEGER     NOT NULL,
    orders       INTEGER     NOT NULL DEFAULT 0,
    rejected     INTEGER     NOT NULL DEFAULT 0,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, trade_date),
    CONSTRAINT stream_session_status CHECK (status IN ('applied', 'empty'))
);

-- Transactional outbox: output messages are written in the same transaction as the state
-- they describe, and published after commit. A crash between commit and publish re-sends
-- them on restart: at-least-once, with a stable key for consumers to dedupe on. The unique
-- key keeps reprocessing from ever queueing a message twice.
CREATE TABLE outbox (
    outbox_id    BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       UUID        NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    topic        TEXT        NOT NULL,
    msg_key      TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    CONSTRAINT outbox_key UNIQUE (run_id, topic, msg_key)
);

CREATE INDEX outbox_pending ON outbox (run_id, outbox_id) WHERE published_at IS NULL;

-- Liveness and lag, written by the consumer so that the API reads health from the
-- database alone.
CREATE TABLE consumer_heartbeat (
    consumer_group    TEXT        PRIMARY KEY,
    run_id            UUID        REFERENCES strategy_run (run_id) ON DELETE SET NULL,
    last_session      DATE,
    lag               BIGINT,
    messages_consumed BIGINT      NOT NULL DEFAULT 0,
    host              TEXT,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
