-- ============================================================
--  AWS DQ FRAMEWORK — REDSHIFT DDL
--  Run this once to set up all supporting tables.
-- ============================================================

-- ── SCHEMAS ──────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS dq_framework;
CREATE SCHEMA IF NOT EXISTS dq_rejects;

-- ── 1. SCHEMA REGISTRY ───────────────────────────────────────
-- Stores the expected column-level schema per source feed.
CREATE TABLE IF NOT EXISTS dq_framework.schema_registry (
    registry_id        BIGINT IDENTITY(1,1),
    source_name        VARCHAR(200)    NOT NULL,
    column_name        VARCHAR(200)    NOT NULL,
    expected_dtype     VARCHAR(100)    NOT NULL,   -- e.g. 'bigint', 'decimal(18,4)', 'date'
    ordinal_position   INT             NOT NULL,
    is_nullable        BOOLEAN         DEFAULT TRUE,
    is_critical        BOOLEAN         DEFAULT FALSE,
    is_active          BOOLEAN         DEFAULT TRUE,
    description        VARCHAR(500),
    created_at         TIMESTAMP       DEFAULT SYSDATE,
    updated_at         TIMESTAMP       DEFAULT SYSDATE,
    PRIMARY KEY (registry_id),
    UNIQUE (source_name, column_name)
)
DISTSTYLE ALL
SORTKEY (source_name, ordinal_position);

-- ── 2. DQ CONFIG TABLE ───────────────────────────────────────
-- Drives runtime check behaviour — no code changes needed.
CREATE TABLE IF NOT EXISTS dq_framework.dq_config (
    config_id          VARCHAR(100)    NOT NULL,
    source_name        VARCHAR(200)    NOT NULL,
    check_name         VARCHAR(100)    NOT NULL,   -- e.g. 'null_checks', 'schema_drift'
    is_enabled         BOOLEAN         DEFAULT TRUE,
    severity           VARCHAR(20)     DEFAULT 'critical',  -- 'critical' | 'warning'
    config_json        SUPER,                      -- flexible per-check settings
    description        VARCHAR(500),
    updated_by         VARCHAR(100),
    updated_at         TIMESTAMP       DEFAULT SYSDATE,
    PRIMARY KEY (config_id),
    UNIQUE (source_name, check_name)
)
DISTSTYLE ALL
SORTKEY (source_name, check_name);

-- ── 3. BUSINESS RULES TABLE ──────────────────────────────────
-- Store custom Spark SQL expressions evaluated per row.
CREATE TABLE IF NOT EXISTS dq_framework.business_rules (
    rule_id            BIGINT IDENTITY(1,1),
    source_name        VARCHAR(200)    NOT NULL,
    rule_name          VARCHAR(200)    NOT NULL,
    rule_expr          VARCHAR(MAX)    NOT NULL,   -- Spark SQL: TRUE = valid row
    severity           VARCHAR(20)     DEFAULT 'warning',
    error_message      VARCHAR(500),
    is_enabled         BOOLEAN         DEFAULT TRUE,
    created_by         VARCHAR(100),
    created_at         TIMESTAMP       DEFAULT SYSDATE,
    PRIMARY KEY (rule_id)
)
DISTSTYLE ALL
SORTKEY (source_name, severity);

-- ── 4. DQ AUDIT LOG ──────────────────────────────────────────
-- One row per check per Glue job run. Full lineage trail.
CREATE TABLE IF NOT EXISTS dq_framework.dq_audit_log (
    audit_id           BIGINT IDENTITY(1,1),
    run_id             VARCHAR(100)    NOT NULL,
    source_name        VARCHAR(200),
    file_name          VARCHAR(1000),
    glue_job_name      VARCHAR(200),
    check_name         VARCHAR(100),
    records_in         BIGINT          DEFAULT 0,
    records_pass       BIGINT          DEFAULT 0,
    records_reject     BIGINT          DEFAULT 0,
    records_warn       BIGINT          DEFAULT 0,
    reject_pct         DECIMAL(6,2)    GENERATED ALWAYS AS
                           (CASE WHEN records_in > 0
                                 THEN records_reject::DECIMAL / records_in * 100
                                 ELSE 0 END),
    status             VARCHAR(20),                -- PASS | FAIL | WARN | SKIPPED
    error_detail       VARCHAR(MAX),
    run_ts             TIMESTAMP       DEFAULT SYSDATE,
    PRIMARY KEY (audit_id)
)
DISTKEY (source_name)
SORTKEY (run_ts, source_name);

-- ── 5. CRITICAL REJECTS ──────────────────────────────────────
-- Hard-rejected rows. Never loaded to target table.
CREATE TABLE IF NOT EXISTS dq_rejects.critical (
    reject_id          BIGINT IDENTITY(1,1),
    run_id             VARCHAR(100),
    source_name        VARCHAR(200),
    file_name          VARCHAR(1000),
    check_name         VARCHAR(100),              -- which check triggered rejection
    _dq_flag           VARCHAR(20)    DEFAULT 'CRITICAL',
    _dq_reason         VARCHAR(MAX),              -- human-readable rejection reason
    _dq_run_id         VARCHAR(100),
    _dq_source         VARCHAR(200),
    _dq_ts             TIMESTAMP,
    raw_record         SUPER,                     -- original row stored as JSON
    rejected_at        TIMESTAMP      DEFAULT SYSDATE,
    PRIMARY KEY (reject_id)
)
DISTKEY (source_name)
SORTKEY (rejected_at, source_name);

-- ── 6. NON-CRITICAL WARNINGS ─────────────────────────────────
-- Soft-reject rows: loaded to target with _dq_flag='WARN'.
CREATE TABLE IF NOT EXISTS dq_rejects.warnings (
    warn_id            BIGINT IDENTITY(1,1),
    run_id             VARCHAR(100),
    source_name        VARCHAR(200),
    file_name          VARCHAR(1000),
    check_name         VARCHAR(100),
    _dq_flag           VARCHAR(20)    DEFAULT 'WARN',
    _dq_reason         VARCHAR(MAX),
    _dq_run_id         VARCHAR(100),
    _dq_source         VARCHAR(200),
    _dq_ts             TIMESTAMP,
    raw_record         SUPER,
    warned_at          TIMESTAMP      DEFAULT SYSDATE,
    PRIMARY KEY (warn_id)
)
DISTKEY (source_name)
SORTKEY (warned_at, source_name);

-- ============================================================
--  SAMPLE SEED DATA — replace with your actual source config
-- ============================================================

-- Register expected schema for 'orders_file'
INSERT INTO dq_framework.schema_registry
    (source_name, column_name, expected_dtype, ordinal_position, is_nullable, is_critical)
VALUES
    ('orders_file', 'order_id',       'bigint',          1, FALSE, TRUE),
    ('orders_file', 'customer_id',    'bigint',          2, FALSE, TRUE),
    ('orders_file', 'order_date',     'date',            3, FALSE, TRUE),
    ('orders_file', 'amount',         'decimal(18,4)',   4, FALSE, TRUE),
    ('orders_file', 'currency',       'varchar(10)',     5, FALSE, FALSE),
    ('orders_file', 'status',         'varchar(50)',     6, TRUE,  FALSE),
    ('orders_file', 'notes',          'varchar(max)',    7, TRUE,  FALSE);

-- Configure DQ checks for 'orders_file'
INSERT INTO dq_framework.dq_config
    (config_id, source_name, check_name, is_enabled, severity, config_json)
VALUES
    ('orders_schema_drift',  'orders_file', 'schema_drift',       TRUE, 'critical',
     JSON_PARSE('{"action":"reject_file","allow_new_cols":false}')),

    ('orders_type_drift',    'orders_file', 'datatype_drift',     TRUE, 'critical',
     JSON_PARSE('{"action":"reject_rows","strict_numeric":true,"date_format":"yyyy-MM-dd"}')),

    ('orders_volume',        'orders_file', 'volume_drift',       TRUE, 'warning',
     JSON_PARSE('{"action":"warn_only","min_rows":100,"max_rows":5000000,"pct_change_threshold":30}')),

    ('orders_nulls',         'orders_file', 'null_checks',        TRUE, 'critical',
     JSON_PARSE('{"action":"reject_rows","critical_columns":["order_id","customer_id","amount"],"null_threshold_pct":5}')),

    ('orders_crit_rejects',  'orders_file', 'critical_rejects',   TRUE, 'critical',
     JSON_PARSE('{"max_reject_pct":5,"notify_sns_arn":"arn:aws:sns:us-east-1:123456789:dq-alerts"}')),

    ('orders_warn_rejects',  'orders_file', 'noncritical_rejects',TRUE, 'warning',
     JSON_PARSE('{"max_warn_pct":20,"load_with_flag":true}'));

-- Add custom business rules for 'orders_file'
INSERT INTO dq_framework.business_rules
    (source_name, rule_name, rule_expr, severity, error_message)
VALUES
    ('orders_file', 'positive_amount',
     'amount > 0',
     'critical', 'Order amount must be greater than zero'),

    ('orders_file', 'valid_currency',
     'currency IN (''USD'', ''EUR'', ''GBP'', ''JPY'')',
     'warning', 'Unrecognised currency code'),

    ('orders_file', 'valid_status',
     'status IN (''PENDING'', ''CONFIRMED'', ''SHIPPED'', ''DELIVERED'', ''CANCELLED'')',
     'warning', 'Invalid order status value'),

    ('orders_file', 'order_date_not_future',
     'order_date <= current_date',
     'critical', 'Order date cannot be in the future');

-- ============================================================
--  USEFUL MONITORING VIEWS
-- ============================================================

CREATE OR REPLACE VIEW dq_framework.v_dq_run_summary AS
SELECT
    run_id,
    source_name,
    file_name,
    MAX(run_ts)                                                    AS run_ts,
    SUM(records_in)                                                AS total_in,
    SUM(records_pass)                                              AS total_pass,
    SUM(records_reject)                                            AS total_reject,
    SUM(records_warn)                                              AS total_warn,
    ROUND(SUM(records_reject)::DECIMAL / NULLIF(SUM(records_in),0) * 100, 2) AS reject_pct,
    CASE WHEN MAX(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) = 1 THEN 'FAIL'
         WHEN MAX(CASE WHEN status = 'WARN' THEN 1 ELSE 0 END) = 1 THEN 'WARN'
         ELSE 'PASS' END                                           AS overall_status
FROM dq_framework.dq_audit_log
GROUP BY 1, 2, 3;

CREATE OR REPLACE VIEW dq_framework.v_recent_critical_rejects AS
SELECT
    c.run_id,
    c.source_name,
    c._dq_reason   AS reject_reason,
    COUNT(*)       AS reject_count,
    MAX(c.rejected_at) AS last_seen
FROM dq_rejects.critical c
WHERE c.rejected_at >= DATEADD(day, -7, SYSDATE)
GROUP BY 1, 2, 3
ORDER BY reject_count DESC;
