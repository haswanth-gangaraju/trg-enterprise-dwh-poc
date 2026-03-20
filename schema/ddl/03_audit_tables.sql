-- ============================================================================
-- TRG Enterprise DWH POC
-- DDL: ETL Audit and Data Quality Log Tables
-- Schema: dw_audit
-- ============================================================================

-- ETL run log: one row per pipeline batch execution
CREATE TABLE IF NOT EXISTS dw_audit.etl_run_log (
    run_id          BIGINT        NOT NULL,   -- auto-increment or UUID
    batch_id        VARCHAR(50)   NOT NULL,   -- matches etl_batch_id on fact tables
    pipeline_name   VARCHAR(100),
    source_system   VARCHAR(50),
    target_table    VARCHAR(100),
    start_time      TIMESTAMP,
    end_time        TIMESTAMP,
    status          VARCHAR(20),             -- RUNNING | SUCCESS | FAILED
    rows_extracted  INT,
    rows_loaded     INT,
    rows_rejected   INT,
    watermark_start TIMESTAMP,
    watermark_end   TIMESTAMP,
    error_message   VARCHAR(2000),
    CONSTRAINT pk_etl_run_log PRIMARY KEY (run_id)
);

-- Data quality assertion log: one row per assertion check per ETL run
CREATE TABLE IF NOT EXISTS dw_audit.dq_assertion_log (
    assertion_id    BIGINT        NOT NULL,
    run_id          BIGINT,                  -- FK → etl_run_log.run_id
    batch_id        VARCHAR(50),
    table_name      VARCHAR(100),
    assertion_name  VARCHAR(200),
    assertion_type  VARCHAR(50),             -- NOT_NULL | UNIQUE | REFERENTIAL | BUSINESS_RULE | ROW_COUNT
    column_name     VARCHAR(100),
    status          VARCHAR(10),             -- PASS | FAIL | WARN
    rows_checked    INT,
    rows_failed     INT,
    threshold_pct   DECIMAL(5,2),
    checked_at      TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    detail_message  VARCHAR(2000),
    CONSTRAINT pk_dq_assertion_log PRIMARY KEY (assertion_id)
);

-- SCD change history log: tracks every SCD Type 2 dimension update
CREATE TABLE IF NOT EXISTS dw_audit.scd_change_log (
    change_id       BIGINT        NOT NULL,
    dimension_table VARCHAR(100),
    natural_key     VARCHAR(100),
    changed_columns VARCHAR(2000),          -- JSON array of changed column names
    old_values      VARCHAR(4000),          -- JSON of old values
    new_values      VARCHAR(4000),          -- JSON of new values
    changed_at      TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
    batch_id        VARCHAR(50),
    CONSTRAINT pk_scd_change_log PRIMARY KEY (change_id)
);
