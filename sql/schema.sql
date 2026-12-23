CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS silver.events (
    event_id            VARCHAR PRIMARY KEY,
    event_timestamp     TIMESTAMP NOT NULL,
    authentication_type VARCHAR   NOT NULL,
    service_id          VARCHAR   NOT NULL,
    region              VARCHAR   NOT NULL,
    status              VARCHAR   NOT NULL CHECK (status IN ('SUCCESS', 'FAILURE')),
    response_time_ms    INTEGER   NOT NULL CHECK (response_time_ms >= 0),
    failure_reason      VARCHAR,
    source_system       VARCHAR   NOT NULL,
    is_late             BOOLEAN   NOT NULL,
    payload_hash        VARCHAR   NOT NULL,
    file_hash           VARCHAR   NOT NULL,
    row_number          INTEGER   NOT NULL,
    run_id              VARCHAR   NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine.events (
    file_hash   VARCHAR   NOT NULL,
    row_number  INTEGER   NOT NULL,
    source_file VARCHAR   NOT NULL,
    reasons     VARCHAR   NOT NULL,   -- semicolon separated codes
    raw_record  VARCHAR   NOT NULL,   -- original values as JSON
    run_id      VARCHAR   NOT NULL,
    rejected_at TIMESTAMP NOT NULL,
    PRIMARY KEY (file_hash, row_number)
);

-- One row per distinct file content. This is what makes ingestion incremental.
CREATE TABLE IF NOT EXISTS meta.files (
    file_hash    VARCHAR PRIMARY KEY,
    source_file  VARCHAR   NOT NULL,
    status       VARCHAR   NOT NULL,  -- PROCESSED or REJECTED
    rows_read    INTEGER   NOT NULL,
    inserted     INTEGER   NOT NULL,
    duplicates   INTEGER   NOT NULL,
    quarantined  INTEGER   NOT NULL,
    late         INTEGER   NOT NULL,
    error        VARCHAR,
    run_id       VARCHAR   NOT NULL,
    processed_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS meta.runs (
    run_id         VARCHAR PRIMARY KEY,
    started_at     TIMESTAMP NOT NULL,
    finished_at    TIMESTAMP,
    status         VARCHAR   NOT NULL, -- RUNNING, SUCCESS or FAILED
    files_processed INTEGER DEFAULT 0,
    files_skipped  INTEGER DEFAULT 0,
    files_rejected INTEGER DEFAULT 0,
    rows_read      INTEGER DEFAULT 0,
    inserted       INTEGER DEFAULT 0,
    duplicates     INTEGER DEFAULT 0,
    quarantined    INTEGER DEFAULT 0,
    late           INTEGER DEFAULT 0,
    hours_refreshed INTEGER DEFAULT 0,
    alerts         INTEGER DEFAULT 0,
    error          VARCHAR
);

-- Hours whose gold rows are stale. Written in the same transaction as silver and
-- cleared only after publishing, so a crash in between is repaired by the next run.
CREATE TABLE IF NOT EXISTS meta.dirty_hours (event_hour TIMESTAMP PRIMARY KEY);

CREATE TABLE IF NOT EXISTS gold.hourly_metrics (
    event_hour TIMESTAMP, service_id VARCHAR, region VARCHAR, authentication_type VARCHAR,
    events BIGINT, failures BIGINT, response_time_sum BIGINT
);

CREATE TABLE IF NOT EXISTS gold.hourly_failures (
    event_hour TIMESTAMP, service_id VARCHAR, region VARCHAR, authentication_type VARCHAR,
    failure_reason VARCHAR, failures BIGINT
);

-- Percentiles cannot be re-aggregated, so they are stored per single dimension.
CREATE TABLE IF NOT EXISTS gold.hourly_health (
    event_hour TIMESTAMP, dimension VARCHAR, dimension_value VARCHAR,
    events BIGINT, failures BIGINT, failure_rate DOUBLE,
    avg_ms DOUBLE, p50_ms DOUBLE, p95_ms DOUBLE
);

CREATE TABLE IF NOT EXISTS gold.alerts (
    event_hour TIMESTAMP, dimension VARCHAR, dimension_value VARCHAR,
    alert_type VARCHAR,                -- FAILURE_RATE or LATENCY
    observed DOUBLE, baseline DOUBLE, score DOUBLE, events BIGINT, severity VARCHAR
);
