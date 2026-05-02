-- =============================================================================
-- Account B — Redshift Serverless Initial Setup Script
-- Run once after the redshift-serverless CloudFormation stack deploys.
--
-- Execution: Use the Redshift Query Editor v2 or the redshift-data CLI:
--   aws redshift-data execute-statement \
--     --workgroup-name datalake-wg \
--     --database datalake \
--     --sql file://setup_redshift.sql
-- =============================================================================

-- =============================================================================
-- SECTION 1: Create ETL Service User
-- The password is managed by Secrets Manager; this establishes the user so
-- the rotation Lambda can set and rotate the initial credential.
-- =============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_user WHERE usename = 'etl_service_user') THEN
        -- Password is immediately rotated by Secrets Manager after creation;
        -- the placeholder here only needs to satisfy Redshift's password policy.
        CREATE USER etl_service_user PASSWORD 'TempP@ss1_ReplaceViaSecretsManager'
            NOCREATEDB
            NOCREATEUSER
            CONNECTION LIMIT 20;
        RAISE INFO 'Created user: etl_service_user';
    ELSE
        RAISE INFO 'User etl_service_user already exists — skipping creation';
    END IF;
END;
$$;

-- =============================================================================
-- SECTION 2: Create Read-Only Analytics User (for BI tool access)
-- =============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_user WHERE usename = 'analytics_reader') THEN
        CREATE USER analytics_reader PASSWORD 'TempP@ss2_ReplaceViaSecretsManager'
            NOCREATEDB
            NOCREATEUSER
            CONNECTION LIMIT 50;
        RAISE INFO 'Created user: analytics_reader';
    ELSE
        RAISE INFO 'User analytics_reader already exists — skipping';
    END IF;
END;
$$;

-- =============================================================================
-- SECTION 3: Groups for Role-Based Access
-- =============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_group WHERE groname = 'etl_writers') THEN
        CREATE GROUP etl_writers;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_group WHERE groname = 'analytics_readers') THEN
        CREATE GROUP analytics_readers;
    END IF;
END;
$$;

ALTER GROUP etl_writers      ADD USER etl_service_user;
ALTER GROUP analytics_readers ADD USER analytics_reader;

-- =============================================================================
-- SECTION 4: Schema Creation
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dimensional;
CREATE SCHEMA IF NOT EXISTS analytics;

-- ETL writers need full access to staging and dimensional, read on analytics
GRANT USAGE, CREATE ON SCHEMA staging     TO GROUP etl_writers;
GRANT USAGE, CREATE ON SCHEMA dimensional TO GROUP etl_writers;
GRANT USAGE          ON SCHEMA analytics  TO GROUP etl_writers;

GRANT ALL ON ALL TABLES IN SCHEMA staging     TO GROUP etl_writers;
GRANT ALL ON ALL TABLES IN SCHEMA dimensional TO GROUP etl_writers;
GRANT ALL ON ALL TABLES IN SCHEMA analytics   TO GROUP etl_writers;

ALTER DEFAULT PRIVILEGES IN SCHEMA staging     GRANT ALL ON TABLES TO GROUP etl_writers;
ALTER DEFAULT PRIVILEGES IN SCHEMA dimensional GRANT ALL ON TABLES TO GROUP etl_writers;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics   GRANT ALL ON TABLES TO GROUP etl_writers;

-- Analytics readers: SELECT only on dimensional and analytics schemas
GRANT USAGE  ON SCHEMA dimensional TO GROUP analytics_readers;
GRANT USAGE  ON SCHEMA analytics   TO GROUP analytics_readers;
GRANT SELECT ON ALL TABLES IN SCHEMA dimensional TO GROUP analytics_readers;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics   TO GROUP analytics_readers;
ALTER DEFAULT PRIVILEGES IN SCHEMA dimensional GRANT SELECT ON TABLES TO GROUP analytics_readers;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics   GRANT SELECT ON TABLES TO GROUP analytics_readers;

-- =============================================================================
-- SECTION 5: Parameter Group Configurations
-- Applied via workgroup config parameters in CloudFormation; verified here.
-- =============================================================================

-- Confirm settings (read-only verification)
SELECT name, setting
FROM pg_settings
WHERE name IN (
    'enable_user_activity_logging',
    'search_path',
    'datestyle'
)
ORDER BY name;

-- =============================================================================
-- SECTION 6: Create External Schema (Glue Data Catalog Federation)
-- Allows Redshift to query S3 data registered in the Glue Catalog via
-- Lake Formation TBAC without physically copying it into Redshift.
-- =============================================================================

CREATE EXTERNAL SCHEMA IF NOT EXISTS glue_raw
FROM DATA CATALOG
DATABASE 'datalake_raw'
IAM_ROLE 'arn:aws:iam::ACCOUNT_B_ID:role/RedshiftServerlessRole-AccountB,arn:aws:iam::ACCOUNT_A_ID:role/CrossAccountRedshiftRole-AccountA'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

CREATE EXTERNAL SCHEMA IF NOT EXISTS glue_staging
FROM DATA CATALOG
DATABASE 'datalake_staging'
IAM_ROLE 'arn:aws:iam::ACCOUNT_B_ID:role/RedshiftServerlessRole-AccountB,arn:aws:iam::ACCOUNT_A_ID:role/CrossAccountRedshiftRole-AccountA'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

GRANT USAGE ON SCHEMA glue_raw     TO GROUP etl_writers;
GRANT USAGE ON SCHEMA glue_staging TO GROUP etl_writers;
GRANT SELECT ON ALL TABLES IN SCHEMA glue_raw     TO GROUP etl_writers;
GRANT SELECT ON ALL TABLES IN SCHEMA glue_staging TO GROUP etl_writers;

-- =============================================================================
-- SECTION 7: Materialized View for Fraud Dashboard
-- Pre-computes the fraud summary used by the daily UNLOAD operation.
-- AUTO REFRESH keeps it current without manual REFRESH MATERIALIZED VIEW calls.
-- =============================================================================

CREATE MATERIALIZED VIEW analytics.mv_daily_fraud_summary
AUTO REFRESH YES
AS
SELECT
    fe.event_date,
    du.country_code,
    dp.product_category,
    du.channel,
    COUNT(*)                                            AS total_events,
    SUM(CASE WHEN fe.is_fraud_flag THEN 1 ELSE 0 END)  AS fraud_events,
    ROUND(
        SUM(CASE WHEN fe.is_fraud_flag THEN 1.0 ELSE 0.0 END) / NULLIF(COUNT(*), 0) * 100,
        2
    )                                                   AS fraud_rate_pct,
    SUM(CASE WHEN fe.is_fraud_flag THEN fe.net_revenue ELSE 0 END) AS fraud_revenue_at_risk
FROM dimensional.fact_events fe
JOIN dimensional.dim_user    du ON fe.user_key    = du.user_key    AND du.is_current = TRUE
JOIN dimensional.dim_product dp ON fe.product_key = dp.product_key AND dp.is_current = TRUE
GROUP BY 1, 2, 3, 4;

-- =============================================================================
-- SECTION 8: Stored Procedure — Populate Date Dimension
-- One-time seed for the dim_date table covering 10 years of dates.
-- =============================================================================

CREATE OR REPLACE PROCEDURE dimensional.sp_populate_dim_date(
    p_start_date DATE DEFAULT '2020-01-01',
    p_end_date   DATE DEFAULT '2030-12-31'
)
AS $$
DECLARE
    v_current_date DATE := p_start_date;
    v_count        INTEGER := 0;
BEGIN
    DELETE FROM dimensional.dim_date
    WHERE full_date BETWEEN p_start_date AND p_end_date;

    WHILE v_current_date <= p_end_date LOOP
        INSERT INTO dimensional.dim_date (
            date_key, full_date, year, quarter, month, month_name,
            week_of_year, day_of_month, day_of_week, day_name,
            is_weekend, is_month_end, fiscal_year, fiscal_quarter
        ) VALUES (
            CAST(TO_CHAR(v_current_date, 'YYYYMMDD') AS INTEGER),
            v_current_date,
            EXTRACT(YEAR    FROM v_current_date),
            EXTRACT(QUARTER FROM v_current_date),
            EXTRACT(MONTH   FROM v_current_date),
            TRIM(TO_CHAR(v_current_date, 'Month')),
            EXTRACT(WEEK    FROM v_current_date),
            EXTRACT(DAY     FROM v_current_date),
            EXTRACT(DOW     FROM v_current_date),
            TRIM(TO_CHAR(v_current_date, 'Day')),
            EXTRACT(DOW FROM v_current_date) IN (0, 6),
            v_current_date = LAST_DAY(v_current_date),
            EXTRACT(YEAR FROM v_current_date),
            EXTRACT(QUARTER FROM v_current_date)
        );

        v_current_date := v_current_date + INTERVAL '1 day';
        v_count        := v_count + 1;
    END LOOP;

    RAISE INFO 'Inserted % rows into dimensional.dim_date', v_count;
END;
$$ LANGUAGE plpgsql;

-- Seed the date dimension
CALL dimensional.sp_populate_dim_date('2020-01-01', '2030-12-31');

-- =============================================================================
-- SECTION 9: Verification Queries
-- =============================================================================

-- Verify schemas
SELECT schema_name FROM information_schema.schemata
WHERE schema_name IN ('staging', 'dimensional', 'analytics', 'glue_raw', 'glue_staging')
ORDER BY schema_name;

-- Verify users and groups
SELECT u.usename, g.groname
FROM pg_user u
JOIN pg_group g ON u.usesysid = ANY(g.grolist)
WHERE u.usename IN ('etl_service_user', 'analytics_reader')
ORDER BY u.usename, g.groname;

-- Verify dim_date seed
SELECT COUNT(*) AS date_rows, MIN(full_date) AS min_date, MAX(full_date) AS max_date
FROM dimensional.dim_date;

RAISE INFO 'Redshift setup complete. Replace ACCOUNT_A_ID and ACCOUNT_B_ID placeholders in external schema DDL before production use.';
