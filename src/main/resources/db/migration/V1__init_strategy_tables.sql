-- V1: Initial schema for lose-your-money-strategy (Stage 5)
-- Stores incoming candles, recommendations linked to source_event_id (UNIQUE),
-- per-(run_id, ticker) strategy state with sliding candle window, and execution results.

CREATE TABLE incoming_candles (
    event_id        VARCHAR(128) PRIMARY KEY,
    correlation_id  VARCHAR(256) NOT NULL,
    run_id          VARCHAR(128) NOT NULL,
    ticker          VARCHAR(32)  NOT NULL,
    lot_size        INTEGER      NOT NULL,
    timeframe       VARCHAR(16)  NOT NULL,
    sequence_number BIGINT       NOT NULL,
    candle_time     TIMESTAMP WITH TIME ZONE NOT NULL,
    trading_date    DATE,
    session_phase   VARCHAR(32),
    open_price      NUMERIC(20, 8) NOT NULL,
    high_price      NUMERIC(20, 8) NOT NULL,
    low_price       NUMERIC(20, 8) NOT NULL,
    close_price     NUMERIC(20, 8) NOT NULL,
    volume          BIGINT       NOT NULL,
    received_at     TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_incoming_candles_run_ticker_seq
    ON incoming_candles (run_id, ticker, sequence_number DESC);

CREATE TABLE strategy_states (
    run_id               VARCHAR(128) NOT NULL,
    ticker               VARCHAR(32)  NOT NULL,
    current_trading_date DATE,
    last_sequence_number BIGINT,
    last_known_lot_size  INTEGER      NOT NULL DEFAULT 1,
    open_position_lots   INTEGER      NOT NULL DEFAULT 0,
    last_execution_seq   BIGINT,
    window_candles_json  TEXT         NOT NULL,
    updated_at           TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (run_id, ticker)
);

CREATE TABLE recommendations (
    recommendation_id   VARCHAR(128) PRIMARY KEY,
    source_event_id     VARCHAR(128) NOT NULL UNIQUE REFERENCES incoming_candles(event_id),
    correlation_id      VARCHAR(256) NOT NULL,
    causation_id        VARCHAR(128) NOT NULL,
    run_id              VARCHAR(128) NOT NULL,
    ticker              VARCHAR(32)  NOT NULL,
    sequence_number     BIGINT       NOT NULL,
    signal              VARCHAR(16)  NOT NULL,
    confidence          DOUBLE PRECISION NOT NULL,
    suggested_quantity  INTEGER      NOT NULL,
    data_quality        VARCHAR(16)  NOT NULL,
    reason              TEXT         NOT NULL,
    processing_time_ms  BIGINT       NOT NULL,
    metadata_json       TEXT         NOT NULL,
    publish_status      VARCHAR(16)  NOT NULL DEFAULT 'PENDING',
    created_at          TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_recommendations_run_ticker_seq
    ON recommendations (run_id, ticker, sequence_number DESC);

CREATE TABLE processed_execution_results (
    execution_event_id VARCHAR(128) PRIMARY KEY,
    execution_id       VARCHAR(128) NOT NULL UNIQUE,
    recommendation_id  VARCHAR(128),
    run_id             VARCHAR(128) NOT NULL,
    ticker             VARCHAR(32)  NOT NULL,
    sequence_number    BIGINT       NOT NULL,
    execution_status   VARCHAR(32),
    position_lots      INTEGER      NOT NULL,
    processed_at       TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);
