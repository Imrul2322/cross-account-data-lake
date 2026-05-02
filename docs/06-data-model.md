# Data Model

## 1. Overview

The data warehouse layer uses a **Kimball-style Star Schema** in Amazon Redshift Serverless. The star schema is optimised for analytical queries: a central fact table (transactional events) surrounded by smaller dimension tables (user, product, date). Joins are always from the fact table outward — never between dimensions — keeping query plans simple and predictable.

**Database:** `datalake`
**Schemas:** `staging` | `dimensional` | `analytics` | `glue_raw` | `glue_staging`

---

## 2. Schema Architecture

```
datalake (database)
│
├── staging              ← Intermediate landing zone for Glue COPY output
│   ├── events_YYYYMMDD  ← Date-named staging tables (rotated after MERGE)
│   └── etl_audit_log    ← Stored procedure execution history
│
├── dimensional          ← Star schema (Kimball model)
│   ├── fact_events      ← Central fact table (one row per event)
│   ├── dim_user         ← User dimension (SCD Type 2)
│   ├── dim_product      ← Product dimension (SCD Type 2)
│   └── dim_date         ← Date dimension (static calendar table)
│
├── analytics            ← Pre-aggregated views and materialized views
│   ├── daily_revenue_summary  ← Daily aggregate (refreshed by stored proc)
│   └── mv_daily_fraud_summary ← Materialized view (AUTO REFRESH)
│
├── glue_raw             ← External schema pointing to Glue Catalog datalake_raw
└── glue_staging         ← External schema pointing to Glue Catalog datalake_staging
```

---

## 3. Dimensional Tables

### `dimensional.dim_date`

A static calendar lookup table covering 2020–2030. Populated once by `sp_populate_dim_date` during environment bootstrap.

| Column | Type | Description |
|---|---|---|
| `date_key` | INTEGER PK | YYYYMMDD integer (e.g. `20260501`) — the join key used in `fact_events` |
| `full_date` | DATE | Calendar date |
| `year` | SMALLINT | 4-digit year |
| `quarter` | SMALLINT | 1–4 |
| `month` | SMALLINT | 1–12 |
| `month_name` | VARCHAR(10) | `January` through `December` |
| `week_of_year` | SMALLINT | ISO week number 1–53 |
| `day_of_month` | SMALLINT | 1–31 |
| `day_of_week` | SMALLINT | 0 (Sunday) through 6 (Saturday) |
| `day_name` | VARCHAR(10) | `Monday` through `Sunday` |
| `is_weekend` | BOOLEAN | TRUE for Saturday and Sunday |
| `is_month_end` | BOOLEAN | TRUE if last day of month |
| `fiscal_year` | SMALLINT | Fiscal year (defaults to calendar year) |
| `fiscal_quarter` | SMALLINT | Fiscal quarter (defaults to calendar quarter) |

**Distribution style:** `ALL` — replicated to every Redshift node for fast local joins.
**Sort key:** `date_key`

---

### `dimensional.dim_user`

Tracks users and their attributes over time using **Slow Changing Dimension Type 2 (SCD2)**.

| Column | Type | Description |
|---|---|---|
| `user_key` | BIGINT IDENTITY PK | Surrogate key (auto-incremented) |
| `user_id` | BIGINT | Natural key from source system |
| `country_code` | CHAR(2) | ISO 3166-1 alpha-2 country |
| `channel` | VARCHAR(32) | Acquisition channel (web, mobile, partner) |
| `first_seen_at` | TIMESTAMP | Earliest event timestamp for this user |
| `last_seen_at` | TIMESTAMP | Most recent event timestamp for this user |
| `effective_from` | DATE | Date this version became active |
| `effective_to` | DATE | Date this version was superseded (NULL = current) |
| `is_current` | BOOLEAN | TRUE for the active version |
| `created_at` | TIMESTAMP | Row creation time |
| `updated_at` | TIMESTAMP | Row last updated time |

**Distribution style:** `ALL` — small dimension; replicated for fast local joins.
**Sort key:** `(user_id, effective_from)`
**Unique constraint:** `(user_id)` WHERE `is_current = TRUE`

**SCD2 Behaviour Example:**

```
Day 1: User 42 signs up from GB via mobile
  user_key=1, user_id=42, country=GB, channel=mobile,
  effective_from=2026-01-01, effective_to=NULL, is_current=TRUE

Day 90: User 42 moves to US and uses web channel
  Existing row updated:
    user_key=1, effective_to=2026-03-31, is_current=FALSE
  New row inserted:
    user_key=2, user_id=42, country=US, channel=web,
    effective_from=2026-04-01, effective_to=NULL, is_current=TRUE

Historical fact rows from Day 1-89 still join to user_key=1 (GB/mobile)
Historical fact rows from Day 90+ join to user_key=2 (US/web)
```

---

### `dimensional.dim_product`

Tracks product attributes with SCD Type 2.

| Column | Type | Description |
|---|---|---|
| `product_key` | BIGINT IDENTITY PK | Surrogate key |
| `product_id` | VARCHAR(64) | Natural key |
| `product_name` | VARCHAR(256) | Display name |
| `product_category` | VARCHAR(128) | Category hierarchy (e.g. `Electronics > Phones`) |
| `department_tag` | VARCHAR(64) | Business unit mapping |
| `effective_from` | DATE | Version start |
| `effective_to` | DATE | Version end (NULL = current) |
| `is_current` | BOOLEAN | Active version flag |
| `created_at` / `updated_at` | TIMESTAMP | Audit timestamps |

---

### `dimensional.fact_events`

The central fact table. One row per unique event. All monetary values are in the source currency — currency conversion is applied at the reporting layer.

| Column | Type | Description |
|---|---|---|
| `event_key` | BIGINT IDENTITY | Surrogate key (internal use) |
| `record_id` | VARCHAR(64) | Natural key from source — used for MERGE deduplication |
| `event_date` | DATE | Partition and distribution key |
| `event_timestamp` | TIMESTAMP | Precise event time (UTC) |
| `date_key` | INTEGER FK | References `dim_date.date_key` |
| `user_key` | BIGINT FK | References `dim_user.user_key` (current version at event time) |
| `product_key` | BIGINT FK | References `dim_product.product_key` (current version at event time) |
| `session_id` | VARCHAR(64) | Browser/app session identifier |
| `event_type` | VARCHAR(64) | `page_view`, `add_to_cart`, `purchase`, `refund`, etc. |
| `quantity` | BIGINT | Units in transaction |
| `unit_price` | DECIMAL(18,4) | Price per unit in source currency |
| `discount_pct` | DECIMAL(5,4) | Discount rate applied (0.0–1.0) |
| `gross_revenue` | DECIMAL(18,4) | `quantity × unit_price` |
| `net_revenue` | DECIMAL(18,4) | `gross_revenue × (1 - discount_pct)` |
| `currency_code` | CHAR(3) | ISO 4217 currency (e.g. `USD`, `EUR`, `GBP`) |
| `is_fraud_flag` | BOOLEAN | Set by upstream fraud detection system |
| `etl_processed_at` | TIMESTAMP | When ETL job processed this record |
| `created_at` | TIMESTAMP | Row insertion time |

**Distribution key:** `event_date` — time-range queries (the most common analytical pattern) hash to the same node slices.
**Sort key:** `COMPOUND (event_date, event_type, user_key)` — compound sort key accelerates the most common filter patterns.

---

## 4. Stored Procedure: `sp_merge_events_to_dimensional`

**Schema:** `staging`
**Called by:** MWAA `merge_staging_to_dimensional` task

### Purpose

Implements the daily ETL load from the staging landing zone into the dimensional model. The procedure is designed to be **idempotent** — running it twice for the same partition date produces the same result.

### Parameters

| Parameter | Type | Description |
|---|---|---|
| `p_partition_date` | DATE | Logical processing date (`{{ ds }}` from Airflow) |
| `p_source_table` | TEXT | Fully qualified staging table (e.g. `staging.events_20260501`) |
| `p_target_fact` | TEXT | Fact table name (`dimensional.fact_events`) |
| `p_target_dim_user` | TEXT | User dimension table |
| `p_target_dim_product` | TEXT | Product dimension table |

### Execution Steps

```
Step 1: Validate source table exists
  └── Raises EXCEPTION if table not found (prevents silent empty loads)

Step 2: Upsert dim_date row for partition date
  └── Idempotent INSERT WHERE NOT EXISTS

Step 3: SCD2 update — dim_user
  ├── Identify users with changed country_code or channel
  ├── UPDATE existing current rows: set effective_to, is_current=FALSE
  └── INSERT new current rows with new attribute values

Step 4: SCD2 update — dim_product
  ├── Identify products with changed name or category
  ├── UPDATE existing current rows
  └── INSERT new current rows

Step 5: MERGE into fact_events (Redshift native MERGE statement)
  ├── WHEN MATCHED: UPDATE gross_revenue, net_revenue, is_fraud_flag
  └── WHEN NOT MATCHED: INSERT full row

Step 6: Refresh analytics.daily_revenue_summary
  ├── DELETE WHERE event_date = p_partition_date
  └── INSERT fresh aggregation

Step 7: VACUUM + ANALYZE
  ├── VACUUM DELETE ONLY fact_events TO 95 PERCENT
  ├── ANALYZE fact_events
  ├── ANALYZE dim_user
  └── ANALYZE dim_product

Step 8: Write audit log row to staging.etl_audit_log
```

### Idempotency Design

The MERGE operation uses `record_id` as the natural key for matching:

```sql
MERGE INTO dimensional.fact_events AS target
USING (SELECT ... FROM staging.events_YYYYMMDD ...) AS source
ON target.record_id = source.record_id
WHEN MATCHED THEN UPDATE SET gross_revenue = ..., net_revenue = ...
WHEN NOT MATCHED THEN INSERT (record_id, ...) VALUES (source.record_id, ...);
```

Re-running this for the same partition date will:
- Update any records that changed (e.g. fraud flag updated)
- Skip records that haven't changed (no duplicate rows)
- Insert any records that arrived late (appended to the staging table after first run)

---

## 5. Analytics Layer

### `analytics.daily_revenue_summary`

A physical aggregate table refreshed inside the stored procedure on every pipeline run. Provides the fastest possible query time for BI dashboards querying daily summaries.

| Column | Type | Description |
|---|---|---|
| `event_date` | DATE | |
| `product_category` | VARCHAR(128) | |
| `country_code` | CHAR(2) | |
| `channel` | VARCHAR(32) | |
| `event_count` | BIGINT | Total events |
| `total_gross_revenue` | DECIMAL(22,4) | |
| `total_net_revenue` | DECIMAL(22,4) | |
| `avg_order_value` | DECIMAL(18,4) | |
| `fraud_event_count` | BIGINT | |
| `refreshed_at` | TIMESTAMP | Last refresh time |

### `analytics.mv_daily_fraud_summary`

A Redshift **Materialized View** with `AUTO REFRESH YES`. Redshift automatically refreshes it in the background when `fact_events` is updated — no manual REFRESH call required.

```sql
CREATE MATERIALIZED VIEW analytics.mv_daily_fraud_summary
AUTO REFRESH YES AS
SELECT
    fe.event_date,
    du.country_code,
    dp.product_category,
    COUNT(*)                                      AS total_events,
    SUM(CASE WHEN fe.is_fraud_flag THEN 1 ELSE 0 END) AS fraud_events,
    ROUND(fraud_events / NULLIF(total_events,0) * 100, 2) AS fraud_rate_pct,
    SUM(CASE WHEN fe.is_fraud_flag THEN net_revenue ELSE 0 END) AS fraud_revenue_at_risk
FROM dimensional.fact_events fe
JOIN dimensional.dim_user    du ON ...
JOIN dimensional.dim_product dp ON ...
GROUP BY 1, 2, 3;
```

---

## 6. External Schemas (Federated Query)

Redshift can query S3 data registered in the Glue Catalog directly — without COPY — using external schemas backed by Lake Formation TBAC.

```sql
CREATE EXTERNAL SCHEMA glue_raw
FROM DATA CATALOG
DATABASE 'datalake_raw'
IAM_ROLE 'arn:aws:iam::<B>:role/RedshiftServerlessRole-AccountB,
          arn:aws:iam::<A>:role/CrossAccountRedshiftRole-AccountA'
CREATE EXTERNAL DATABASE IF NOT EXISTS;
```

This enables Redshift to run federated queries like:

```sql
-- Join Redshift dimensional table with raw S3 data (without COPY)
SELECT fe.record_id, raw.raw_payload_json
FROM dimensional.fact_events fe
JOIN glue_raw.events raw ON fe.record_id = raw.record_id
WHERE fe.event_date = CURRENT_DATE - 1
  AND fe.is_fraud_flag = TRUE;
```

The IAM role chain in `IAM_ROLE` means Redshift assumes the Account A cross-account role at query time, and Lake Formation TBAC is evaluated against the calling role's grants.

---

## 7. ETL Audit Log

Every stored procedure execution writes a row to `staging.etl_audit_log`:

| Column | Type | Description |
|---|---|---|
| `log_id` | BIGINT IDENTITY | Auto-incremented |
| `procedure_name` | VARCHAR(256) | `sp_merge_events_to_dimensional` |
| `partition_date` | DATE | Processing date |
| `rows_merged_fact` | BIGINT | Rows inserted or updated in fact table |
| `dim_user_scd_updates` | BIGINT | SCD2 rows versioned in dim_user |
| `dim_product_scd_updates` | BIGINT | SCD2 rows versioned in dim_product |
| `start_time` | TIMESTAMP | Procedure start |
| `end_time` | TIMESTAMP | Procedure end |
| `duration_seconds` | INTEGER | Elapsed seconds |
| `status` | VARCHAR(16) | `SUCCESS` or `FAILED` |
| `error_message` | VARCHAR(4096) | SQL error message if FAILED |

Query example — last 7 days of pipeline runs:

```sql
SELECT partition_date, status, rows_merged_fact, duration_seconds, error_message
FROM staging.etl_audit_log
WHERE procedure_name = 'sp_merge_events_to_dimensional'
  AND start_time >= CURRENT_TIMESTAMP - INTERVAL '7 days'
ORDER BY start_time DESC;
```
