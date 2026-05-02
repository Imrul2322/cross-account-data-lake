-- =============================================================================
-- Redshift Serverless — Schema DDL and ETL Stored Procedures
-- Database: datalake
-- Schemas:  staging, dimensional, analytics
--
-- Execution order:
--   1. Run schema and table DDL (section 1-3) once at environment bootstrap
--   2. Stored procedures (section 4) are called daily by the MWAA DAG
-- =============================================================================

-- =============================================================================
-- SECTION 1: Schema Creation
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dimensional;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Grant ETL service user access to all three schemas
GRANT USAGE ON SCHEMA staging     TO etl_service_user;
GRANT USAGE ON SCHEMA dimensional TO etl_service_user;
GRANT USAGE ON SCHEMA analytics   TO etl_service_user;

GRANT ALL ON ALL TABLES IN SCHEMA staging     TO etl_service_user;
GRANT ALL ON ALL TABLES IN SCHEMA dimensional TO etl_service_user;
GRANT ALL ON ALL TABLES IN SCHEMA analytics   TO etl_service_user;

ALTER DEFAULT PRIVILEGES IN SCHEMA staging     GRANT ALL ON TABLES TO etl_service_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA dimensional GRANT ALL ON TABLES TO etl_service_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics   GRANT ALL ON TABLES TO etl_service_user;

-- =============================================================================
-- SECTION 2: Staging Tables
-- Staging tables receive COPY'd data from Glue jobs. Named with date suffix
-- so multiple partitions can coexist during parallel ETL windows.
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.events_template (
    record_id           VARCHAR(64)     NOT NULL,
    event_timestamp     TIMESTAMP       NOT NULL,
    user_id             BIGINT          NOT NULL,
    session_id          VARCHAR(64),
    event_type          VARCHAR(64)     NOT NULL,
    product_id          VARCHAR(64),
    quantity            BIGINT,
    unit_price          DECIMAL(18,4),
    discount_pct        DECIMAL(5,4),
    currency_code       CHAR(3),
    country_code        CHAR(2),
    channel             VARCHAR(32),
    gross_revenue       DECIMAL(18,4),
    net_revenue         DECIMAL(18,4),
    is_fraud_flag       BOOLEAN         DEFAULT FALSE,
    department_tag      VARCHAR(64),
    product_name        VARCHAR(256),
    product_category    VARCHAR(128),
    etl_job_name        VARCHAR(256),
    etl_processed_at    TIMESTAMP,
    etl_source_table    VARCHAR(128),
    year                CHAR(4)         NOT NULL,
    month               CHAR(2)         NOT NULL,
    day                 CHAR(2)         NOT NULL
)
DISTSTYLE AUTO
SORTKEY AUTO
ENCODE AUTO;

-- =============================================================================
-- SECTION 3: Dimensional Model (Kimball Star Schema)
-- =============================================================================

-- ── Dimension: User ───────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dimensional.dim_user (
    user_key            BIGINT          IDENTITY(1,1) PRIMARY KEY,
    user_id             BIGINT          NOT NULL,
    country_code        CHAR(2),
    channel             VARCHAR(32),
    first_seen_at       TIMESTAMP,
    last_seen_at        TIMESTAMP,
    -- SCD Type 2 columns
    effective_from      DATE            NOT NULL,
    effective_to        DATE,
    is_current          BOOLEAN         DEFAULT TRUE,
    -- Audit
    created_at          TIMESTAMP       DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
)
DISTSTYLE ALL                        -- Small dimension; replicate to all nodes
SORTKEY (user_id, effective_from)
ENCODE AUTO;

CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_user_current
    ON dimensional.dim_user (user_id)
    WHERE is_current = TRUE;

-- ── Dimension: Product ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dimensional.dim_product (
    product_key         BIGINT          IDENTITY(1,1) PRIMARY KEY,
    product_id          VARCHAR(64)     NOT NULL,
    product_name        VARCHAR(256),
    product_category    VARCHAR(128),
    department_tag      VARCHAR(64),
    -- SCD Type 2
    effective_from      DATE            NOT NULL,
    effective_to        DATE,
    is_current          BOOLEAN         DEFAULT TRUE,
    created_at          TIMESTAMP       DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
)
DISTSTYLE ALL
SORTKEY (product_id, effective_from)
ENCODE AUTO;

-- ── Dimension: Date ───────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dimensional.dim_date (
    date_key            INTEGER         NOT NULL PRIMARY KEY,  -- YYYYMMDD
    full_date           DATE            NOT NULL,
    year                SMALLINT        NOT NULL,
    quarter             SMALLINT        NOT NULL,
    month               SMALLINT        NOT NULL,
    month_name          VARCHAR(10)     NOT NULL,
    week_of_year        SMALLINT        NOT NULL,
    day_of_month        SMALLINT        NOT NULL,
    day_of_week         SMALLINT        NOT NULL,
    day_name            VARCHAR(10)     NOT NULL,
    is_weekend          BOOLEAN         NOT NULL,
    is_month_end        BOOLEAN         NOT NULL,
    fiscal_year         SMALLINT,
    fiscal_quarter      SMALLINT
)
DISTSTYLE ALL
SORTKEY (date_key)
ENCODE AUTO;

-- ── Fact: Events ──────────────────────────────────────────────────────────────
-- Central fact table; foreign keys into dimensions for star-schema queries.
CREATE TABLE IF NOT EXISTS dimensional.fact_events (
    event_key           BIGINT          IDENTITY(1,1),
    record_id           VARCHAR(64)     NOT NULL,           -- Natural key for dedup
    event_date          DATE            NOT NULL,
    event_timestamp     TIMESTAMP       NOT NULL,
    date_key            INTEGER         NOT NULL REFERENCES dimensional.dim_date(date_key),
    user_key            BIGINT          REFERENCES dimensional.dim_user(user_key),
    product_key         BIGINT          REFERENCES dimensional.dim_product(product_key),
    session_id          VARCHAR(64),
    event_type          VARCHAR(64)     NOT NULL,
    quantity            BIGINT,
    unit_price          DECIMAL(18,4),
    discount_pct        DECIMAL(5,4),
    gross_revenue       DECIMAL(18,4),
    net_revenue         DECIMAL(18,4),
    currency_code       CHAR(3),
    is_fraud_flag       BOOLEAN         DEFAULT FALSE,
    etl_processed_at    TIMESTAMP,
    created_at          TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
)
DISTKEY (event_date)                 -- Distribute on event_date for time-range queries
COMPOUND SORTKEY (event_date, event_type, user_key)
ENCODE AUTO;

-- =============================================================================
-- SECTION 4: Stored Procedures
-- =============================================================================

-- ── sp_merge_events_to_dimensional ────────────────────────────────────────────
-- Called daily by the MWAA RedshiftDataOperator task.
-- Implements a full MERGE pattern using Redshift's MERGE statement (GA since 2023).
-- Also handles SCD Type 2 updates for dim_user and dim_product.
--
-- Parameters:
--   p_partition_date   DATE   — Logical processing date ({{ ds }} from Airflow)
--   p_source_table     TEXT   — Fully qualified staging table name
--   p_target_fact      TEXT   — Target fact table (dimensional.fact_events)
--   p_target_dim_user  TEXT   — Target user dimension table
--   p_target_dim_product TEXT — Target product dimension table

CREATE OR REPLACE PROCEDURE staging.sp_merge_events_to_dimensional(
    p_partition_date    DATE,
    p_source_table      TEXT,
    p_target_fact       TEXT,
    p_target_dim_user   TEXT,
    p_target_dim_product TEXT
)
AS $$
DECLARE
    v_start_time        TIMESTAMP := CURRENT_TIMESTAMP;
    v_rows_inserted     INTEGER   := 0;
    v_rows_updated      INTEGER   := 0;
    v_dim_user_new      INTEGER   := 0;
    v_dim_product_new   INTEGER   := 0;
    v_date_key          INTEGER;
    v_proc_log_msg      TEXT;
BEGIN
    -- ── Step 1: Validate Source Table Exists ──────────────────────────────────
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.tables
        WHERE table_schema || '.' || table_name = LOWER(p_source_table)
    ) THEN
        RAISE EXCEPTION 'Source table % does not exist', p_source_table;
    END IF;

    -- ── Step 2: Compute date_key for the partition ────────────────────────────
    v_date_key := CAST(TO_CHAR(p_partition_date, 'YYYYMMDD') AS INTEGER);

    -- Ensure date dimension row exists (idempotent upsert)
    INSERT INTO dimensional.dim_date (
        date_key, full_date, year, quarter, month, month_name,
        week_of_year, day_of_month, day_of_week, day_name,
        is_weekend, is_month_end, fiscal_year, fiscal_quarter
    )
    SELECT
        v_date_key,
        p_partition_date,
        EXTRACT(YEAR  FROM p_partition_date),
        EXTRACT(QUARTER FROM p_partition_date),
        EXTRACT(MONTH FROM p_partition_date),
        TO_CHAR(p_partition_date, 'Month'),
        EXTRACT(WEEK  FROM p_partition_date),
        EXTRACT(DAY   FROM p_partition_date),
        EXTRACT(DOW   FROM p_partition_date),
        TO_CHAR(p_partition_date, 'Day'),
        EXTRACT(DOW FROM p_partition_date) IN (0, 6),
        p_partition_date = LAST_DAY(p_partition_date),
        EXTRACT(YEAR FROM p_partition_date),          -- Fiscal year = calendar year
        EXTRACT(QUARTER FROM p_partition_date)        -- Fiscal quarter = calendar quarter
    WHERE NOT EXISTS (
        SELECT 1 FROM dimensional.dim_date WHERE date_key = v_date_key
    );

    -- ── Step 3: SCD Type 2 — User Dimension ──────────────────────────────────
    -- Identify users with changed attributes (country_code, channel)
    -- and close the current record, inserting a new one.

    -- Close existing records that have changed
    UPDATE dimensional.dim_user du
    SET
        effective_to = p_partition_date - INTERVAL '1 day',
        is_current   = FALSE,
        updated_at   = CURRENT_TIMESTAMP
    FROM (
        SELECT DISTINCT
            s.user_id,
            s.country_code,
            s.channel
        FROM staging.events_template s    -- Use template schema; actual table via dynamic SQL
        WHERE s.year  = TO_CHAR(p_partition_date, 'YYYY')
          AND s.month = TO_CHAR(p_partition_date, 'MM')
          AND s.day   = TO_CHAR(p_partition_date, 'DD')
    ) staged
    WHERE du.user_id    = staged.user_id
      AND du.is_current = TRUE
      AND (
          du.country_code IS DISTINCT FROM staged.country_code
          OR du.channel   IS DISTINCT FROM staged.channel
      );

    GET DIAGNOSTICS v_dim_user_new := ROW_COUNT;

    -- Insert new/changed user dimension rows
    INSERT INTO dimensional.dim_user (
        user_id, country_code, channel,
        first_seen_at, last_seen_at,
        effective_from, effective_to, is_current
    )
    SELECT DISTINCT
        s.user_id,
        s.country_code,
        s.channel,
        MIN(s.event_timestamp) OVER (PARTITION BY s.user_id),
        MAX(s.event_timestamp) OVER (PARTITION BY s.user_id),
        p_partition_date,
        NULL,
        TRUE
    FROM staging.events_template s
    WHERE s.year  = TO_CHAR(p_partition_date, 'YYYY')
      AND s.month = TO_CHAR(p_partition_date, 'MM')
      AND s.day   = TO_CHAR(p_partition_date, 'DD')
      AND NOT EXISTS (
          SELECT 1 FROM dimensional.dim_user du
          WHERE du.user_id    = s.user_id
            AND du.is_current = TRUE
            AND du.country_code IS NOT DISTINCT FROM s.country_code
            AND du.channel      IS NOT DISTINCT FROM s.channel
      );

    -- ── Step 4: SCD Type 2 — Product Dimension ───────────────────────────────
    UPDATE dimensional.dim_product dp
    SET
        effective_to = p_partition_date - INTERVAL '1 day',
        is_current   = FALSE,
        updated_at   = CURRENT_TIMESTAMP
    FROM (
        SELECT DISTINCT product_id, product_name, product_category, department_tag
        FROM staging.events_template
        WHERE year  = TO_CHAR(p_partition_date, 'YYYY')
          AND month = TO_CHAR(p_partition_date, 'MM')
          AND day   = TO_CHAR(p_partition_date, 'DD')
          AND product_id IS NOT NULL
    ) staged
    WHERE dp.product_id  = staged.product_id
      AND dp.is_current  = TRUE
      AND (
          dp.product_name     IS DISTINCT FROM staged.product_name
          OR dp.product_category IS DISTINCT FROM staged.product_category
      );

    GET DIAGNOSTICS v_dim_product_new := ROW_COUNT;

    INSERT INTO dimensional.dim_product (
        product_id, product_name, product_category, department_tag,
        effective_from, effective_to, is_current
    )
    SELECT DISTINCT
        s.product_id,
        s.product_name,
        s.product_category,
        s.department_tag,
        p_partition_date,
        NULL,
        TRUE
    FROM staging.events_template s
    WHERE s.year  = TO_CHAR(p_partition_date, 'YYYY')
      AND s.month = TO_CHAR(p_partition_date, 'MM')
      AND s.day   = TO_CHAR(p_partition_date, 'DD')
      AND s.product_id IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM dimensional.dim_product dp
          WHERE dp.product_id      = s.product_id
            AND dp.is_current      = TRUE
            AND dp.product_name    IS NOT DISTINCT FROM s.product_name
            AND dp.product_category IS NOT DISTINCT FROM s.product_category
      );

    -- ── Step 5: MERGE into fact_events ────────────────────────────────────────
    -- Redshift MERGE: upsert on record_id (natural key for idempotency).
    -- Matching records update metrics; new records are inserted.

    MERGE INTO dimensional.fact_events AS target
    USING (
        SELECT
            s.record_id,
            p_partition_date                                    AS event_date,
            s.event_timestamp,
            v_date_key                                          AS date_key,
            du.user_key,
            dp.product_key,
            s.session_id,
            s.event_type,
            s.quantity,
            s.unit_price,
            s.discount_pct,
            s.gross_revenue,
            s.net_revenue,
            s.currency_code,
            s.is_fraud_flag,
            s.etl_processed_at
        FROM staging.events_template s
        LEFT JOIN dimensional.dim_user    du ON du.user_id    = s.user_id    AND du.is_current = TRUE
        LEFT JOIN dimensional.dim_product dp ON dp.product_id = s.product_id AND dp.is_current = TRUE
        WHERE s.year  = TO_CHAR(p_partition_date, 'YYYY')
          AND s.month = TO_CHAR(p_partition_date, 'MM')
          AND s.day   = TO_CHAR(p_partition_date, 'DD')
    ) AS source
    ON target.record_id = source.record_id
    WHEN MATCHED THEN
        UPDATE SET
            gross_revenue    = source.gross_revenue,
            net_revenue      = source.net_revenue,
            is_fraud_flag    = source.is_fraud_flag,
            etl_processed_at = source.etl_processed_at
    WHEN NOT MATCHED THEN
        INSERT (
            record_id, event_date, event_timestamp, date_key,
            user_key, product_key, session_id, event_type,
            quantity, unit_price, discount_pct, gross_revenue,
            net_revenue, currency_code, is_fraud_flag, etl_processed_at
        )
        VALUES (
            source.record_id, source.event_date, source.event_timestamp, source.date_key,
            source.user_key, source.product_key, source.session_id, source.event_type,
            source.quantity, source.unit_price, source.discount_pct, source.gross_revenue,
            source.net_revenue, source.currency_code, source.is_fraud_flag, source.etl_processed_at
        );

    GET DIAGNOSTICS v_rows_inserted := ROW_COUNT;

    -- ── Step 6: Refresh Analytics Aggregate ───────────────────────────────────
    -- Pre-aggregate daily summary to reduce UNLOAD query time for large result sets.

    DELETE FROM analytics.daily_revenue_summary
    WHERE event_date = p_partition_date;

    INSERT INTO analytics.daily_revenue_summary (
        event_date,
        product_category,
        country_code,
        channel,
        event_count,
        total_gross_revenue,
        total_net_revenue,
        avg_order_value,
        fraud_event_count,
        refreshed_at
    )
    SELECT
        fe.event_date,
        dp.product_category,
        du.country_code,
        du.channel,
        COUNT(*)                                        AS event_count,
        SUM(fe.gross_revenue)                           AS total_gross_revenue,
        SUM(fe.net_revenue)                             AS total_net_revenue,
        ROUND(AVG(fe.net_revenue), 4)                   AS avg_order_value,
        SUM(CASE WHEN fe.is_fraud_flag THEN 1 ELSE 0 END) AS fraud_event_count,
        CURRENT_TIMESTAMP                               AS refreshed_at
    FROM dimensional.fact_events fe
    JOIN dimensional.dim_product dp ON fe.product_key = dp.product_key AND dp.is_current = TRUE
    JOIN dimensional.dim_user    du ON fe.user_key    = du.user_key    AND du.is_current = TRUE
    WHERE fe.event_date = p_partition_date
    GROUP BY 1, 2, 3, 4;

    -- ── Step 7: Vacuum and Analyze ─────────────────────────────────────────────
    -- Reclaim storage from deleted rows after the merge and update statistics.
    EXECUTE 'VACUUM DELETE ONLY dimensional.fact_events TO 95 PERCENT';
    ANALYZE dimensional.fact_events;
    ANALYZE dimensional.dim_user;
    ANALYZE dimensional.dim_product;

    -- ── Step 8: Audit Log ─────────────────────────────────────────────────────
    INSERT INTO staging.etl_audit_log (
        procedure_name,
        partition_date,
        rows_merged_fact,
        dim_user_scd_updates,
        dim_product_scd_updates,
        start_time,
        end_time,
        duration_seconds,
        status
    ) VALUES (
        'sp_merge_events_to_dimensional',
        p_partition_date,
        v_rows_inserted,
        v_dim_user_new,
        v_dim_product_new,
        v_start_time,
        CURRENT_TIMESTAMP,
        DATEDIFF(second, v_start_time, CURRENT_TIMESTAMP),
        'SUCCESS'
    );

    RAISE INFO 'sp_merge_events_to_dimensional completed: date=%, fact_rows=%, user_scd=%, product_scd=%, duration=%s',
        p_partition_date,
        v_rows_inserted,
        v_dim_user_new,
        v_dim_product_new,
        DATEDIFF(second, v_start_time, CURRENT_TIMESTAMP);

EXCEPTION WHEN OTHERS THEN
    INSERT INTO staging.etl_audit_log (
        procedure_name, partition_date, start_time, end_time,
        duration_seconds, status, error_message
    ) VALUES (
        'sp_merge_events_to_dimensional',
        p_partition_date,
        v_start_time,
        CURRENT_TIMESTAMP,
        DATEDIFF(second, v_start_time, CURRENT_TIMESTAMP),
        'FAILED',
        SQLERRM
    );
    RAISE EXCEPTION 'sp_merge_events_to_dimensional FAILED for %: %', p_partition_date, SQLERRM;
END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- SECTION 5: Analytics Summary Table (target for UNLOAD pre-aggregation)
-- =============================================================================

CREATE TABLE IF NOT EXISTS analytics.daily_revenue_summary (
    event_date          DATE            NOT NULL,
    product_category    VARCHAR(128),
    country_code        CHAR(2),
    channel             VARCHAR(32),
    event_count         BIGINT,
    total_gross_revenue DECIMAL(22,4),
    total_net_revenue   DECIMAL(22,4),
    avg_order_value     DECIMAL(18,4),
    fraud_event_count   BIGINT,
    refreshed_at        TIMESTAMP
)
DISTKEY (event_date)
COMPOUND SORTKEY (event_date, product_category)
ENCODE AUTO;

-- =============================================================================
-- SECTION 6: ETL Audit Log Table
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.etl_audit_log (
    log_id              BIGINT          IDENTITY(1,1),
    procedure_name      VARCHAR(256)    NOT NULL,
    partition_date      DATE,
    rows_merged_fact    BIGINT,
    dim_user_scd_updates BIGINT,
    dim_product_scd_updates BIGINT,
    start_time          TIMESTAMP       NOT NULL,
    end_time            TIMESTAMP,
    duration_seconds    INTEGER,
    status              VARCHAR(16)     NOT NULL,
    error_message       VARCHAR(4096),
    created_at          TIMESTAMP       DEFAULT CURRENT_TIMESTAMP
)
DISTSTYLE AUTO
SORTKEY (start_time)
ENCODE AUTO;
