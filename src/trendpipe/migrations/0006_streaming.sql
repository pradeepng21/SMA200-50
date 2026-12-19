-- 0006: live simulation (Kafka consumer) state and outputs.
--
-- Crash safety: the consumer writes its outputs and its next Kafka offset in one
-- PostgreSQL transaction. After a crash it seeks to the offset stored here, so a
-- message is either fully applied or not applied at all. Every output table also has
-- a natural primary key, so re-processing a message is an upsert, never a second row.

CREATE TABLE consumer_offset (
    run_id      UUID        NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    topic       TEXT        NOT NULL,
    partition   INTEGER     NOT NULL,
    next_offset BIGINT      NOT NULL,     -- next offset to read, the Kafka convention
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, topic, partition),
    CONSTRAINT consumer_offset_nonneg CHECK (next_offset >= 0)
);

-- Bars as accepted by the consumer. The key makes duplicate deliveries harmless.
-- On restart the consumer rebuilds its features from bar_daily (history before the
-- replay) plus these rows, so it keeps no state that the database does not.
CREATE TABLE stream_bar (
    run_id        UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    instrument_id INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    trade_date    DATE             NOT NULL,
    open          DOUBLE PRECISION NOT NULL,
    high          DOUBLE PRECISION NOT NULL,
    low           DOUBLE PRECISION NOT NULL,
    close         DOUBLE PRECISION NOT NULL,
    adj_close     DOUBLE PRECISION NOT NULL,
    volume        BIGINT,
    topic         TEXT             NOT NULL,
    partition     INTEGER          NOT NULL,
    kafka_offset  BIGINT           NOT NULL,
    received_at   TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, instrument_id, trade_date)
);

-- Anything abnormal on the stream: duplicates, late or out-of-order bars, malformed
-- payloads. Keyed by message position, so replaying after a crash does not log twice.
CREATE TABLE stream_event (
    run_id        UUID        NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    topic         TEXT        NOT NULL,
    partition     INTEGER     NOT NULL,
    kafka_offset  BIGINT      NOT NULL,
    event_type    TEXT        NOT NULL,
    instrument_id INTEGER     REFERENCES instrument (instrument_id),
    trade_date    DATE,
    payload       JSONB,
    detail        TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, topic, partition, kafka_offset, event_type),
    CONSTRAINT stream_event_type CHECK (event_type IN ('duplicate', 'late', 'out_of_order', 'malformed'))
);

-- Order intents: the change from current to target weight for one name. The primary
-- key is the idempotency key. Rejected intents stay here with their reasons, so they
-- can be audited.
CREATE TABLE order_intent (
    run_id         UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    decision_date  DATE             NOT NULL,      -- close the targets were computed at
    instrument_id  INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    execution_date DATE,                           -- next session's open
    side           TEXT             NOT NULL,
    current_weight DOUBLE PRECISION NOT NULL,
    target_weight  DOUBLE PRECISION NOT NULL,
    delta_weight   DOUBLE PRECISION NOT NULL,
    status         TEXT             NOT NULL,
    reject_reasons TEXT[],
    created_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, decision_date, instrument_id),
    CONSTRAINT order_intent_side   CHECK (side IN ('BUY', 'SELL')),
    CONSTRAINT order_intent_status CHECK (status IN ('accepted', 'rejected')),
    CONSTRAINT order_intent_delta  CHECK (delta_weight <> 0 AND (side = 'BUY') = (delta_weight > 0)),
    CONSTRAINT order_intent_reason CHECK ((status = 'rejected') = (reject_reasons IS NOT NULL))
);

-- Every pre-trade risk breach with the limit and the value that broke it.
-- instrument_id is NULL for portfolio-level checks such as gross exposure.
CREATE TABLE risk_breach (
    run_id         UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    decision_date  DATE             NOT NULL,
    check_name     TEXT             NOT NULL,
    instrument_id  INTEGER          REFERENCES instrument (instrument_id),
    limit_value    DOUBLE PRECISION,
    observed_value DOUBLE PRECISION,
    reason         TEXT             NOT NULL,
    created_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    CONSTRAINT risk_breach_uq UNIQUE NULLS NOT DISTINCT (run_id, decision_date, check_name, instrument_id),
    CONSTRAINT risk_breach_check CHECK (check_name IN ('per_name_cap', 'gross_cap', 'stale_data'))
);

-- Positions held after the accepted intents for decision_date are executed.
-- In a backtest these equal the targets; in the live simulation a rejected intent
-- makes the two differ, which is why both are stored.
CREATE TABLE position (
    run_id        UUID             NOT NULL REFERENCES strategy_run (run_id) ON DELETE CASCADE,
    decision_date DATE             NOT NULL,
    instrument_id INTEGER          NOT NULL REFERENCES instrument (instrument_id),
    weight        DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (run_id, decision_date, instrument_id),
    CONSTRAINT position_weight CHECK (weight > 0 AND weight <= 1)
);
