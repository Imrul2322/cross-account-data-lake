# Orchestration

## 1. Overview

Amazon MWAA (Managed Workflows for Apache Airflow) provides the orchestration layer. It manages the directed acyclic graph (DAG) that coordinates all pipeline stages, handles retries and alerting on failure, and resolves all credentials from AWS Secrets Manager at runtime without any hard-coded secrets in DAG code.

**DAG file:** `airflow/dags/cross_account_etl_dag.py`
**DAG ID:** `cross_account_serverless_etl`
**Schedule:** `0 2 * * *` (daily at 02:00 UTC)

---

## 2. MWAA Environment Configuration

### Secrets Manager Backend

The MWAA environment is configured with the AWS Secrets Manager secrets backend:

```
secrets.backend = SecretsManagerBackend
connections_prefix = airflow/connections
variables_prefix   = airflow/variables
```

This means:
- Any `Variable.get("account_a_raw_bucket")` call resolves the secret `airflow/variables/account_a_raw_bucket` from Secrets Manager
- Any operator using `aws_conn_id="redshift_default"` resolves `airflow/connections/redshift_default` from Secrets Manager
- Zero credentials appear in DAG code, Airflow metadata database, or environment variables

### Auto-Scaling Workers

```
MinWorkers: 1    ← idle cost minimisation
MaxWorkers: 10   ← handles peak parallelism across multiple DAG runs
Schedulers: 2    ← HA scheduler pair (one active, one standby)
Class: mw1.medium
```

The Celery executor auto-scales workers between `MinWorkers` and `MaxWorkers` based on queue depth. During off-peak hours only 1 worker runs. During the 02:00 UTC window (when all daily DAGs fire), MWAA scales to accommodate concurrent task execution.

---

## 3. DAG Structure

### Default Arguments

```python
DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay":  timedelta(minutes=30),
    "execution_timeout": timedelta(hours=4),
    "email_on_failure": True,
}
```

**Exponential backoff:** On failure, retry 1 waits 5 minutes, retry 2 waits 10 minutes (capped at 30 minutes). This prevents thundering-herd problems when a transient AWS API rate limit triggers multiple simultaneous retries.

**Execution timeout:** Each task is individually limited to 4 hours. A runaway Glue job or stuck Redshift query will not block the pipeline indefinitely.

---

## 4. Task Reference

### Task 1: `dag_start`

**Type:** `EmptyOperator`

**Purpose:** Logical start marker. Provides a clean entry point in the graph view and allows future upstream sensor tasks to be wired in without restructuring the dependency chain.

---

### Task 2: `wait_for_raw_partition`

**Type:** `S3KeySensor`

**Purpose:** Continuously polls Account A's raw S3 bucket for the arrival of the `_SUCCESS` marker file at today's Hive-partitioned prefix. The sensor represents the **contract boundary** between the upstream data producers and this pipeline.

```python
S3KeySensor(
    bucket_name=RAW_BUCKET,
    bucket_key=(
        f"raw/{SOURCE_TABLE}/"
        "year={{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}/"
        "month={{ macros.ds_format(ds, '%Y-%m-%d', '%m') }}/"
        "day={{ macros.ds_format(ds, '%Y-%m-%d', '%d') }}/"
        "_SUCCESS"
    ),
    poke_interval=300,       # 5 minutes between polls
    timeout=60 * 60 * 6,     # 6-hour SLA window
    mode="reschedule",       # Release worker slot between pokes
)
```

**`reschedule` mode explained:**

In `poke` mode, the sensor occupies a Celery worker slot for its entire timeout window (up to 6 hours). With 10 sensors running simultaneously, this fills all 10 worker slots — blocking all other tasks.

In `reschedule` mode, the sensor completes its task instance between pokes, freeing the worker slot. The Airflow scheduler restarts the sensor task after the poke interval. This allows many sensors to run concurrently without starving other tasks.

**Bucket access mechanism:**

MWAA's `MWAAExecutionRole-AccountB` is the caller. The Account A raw bucket policy explicitly allows this role's `s3:GetObject` and `s3:ListBucket` actions. Lake Formation's DESCRIBE grant on `DataQuality=Raw` tables also permits metadata-level access.

---

### Task 3: `check_partition_readiness`

**Type:** `BranchPythonOperator`

**Purpose:** A secondary validation step that performs a cross-account HEAD request to verify the `_SUCCESS` marker exists with valid content. Branches the pipeline:

- If marker found → proceeds to `trigger_glue_crawler`
- If marker missing (e.g. upstream wrote to wrong path) → proceeds to `partition_not_ready`, DAG exits cleanly

```python
def validate_partition_readiness(**context) -> str:
    session = get_cross_account_session(
        role_arn=f"arn:aws:iam::{ACCOUNT_A_ID}:role/CrossAccountMWAARole-AccountA",
        external_id=f"mwaa-cross-account-{ENVIRONMENT}",
        session_name=f"mwaa-validate-{execution_date}",
    )
    s3 = session.client("s3")
    try:
        s3.head_object(Bucket=RAW_BUCKET, Key=success_key)
        return "trigger_glue_crawler"    # branch: proceed
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return "partition_not_ready" # branch: skip
        raise
```

---

### Task 4: `partition_not_ready`

**Type:** `EmptyOperator`

**Purpose:** Terminal node for the "no data" branch. Allows the DAG to complete with `SUCCESS` status rather than `FAILED` when upstream data simply hasn't arrived (which is a normal operational condition, not an error).

---

### Task 5: `trigger_glue_crawler`

**Type:** `GlueCrawlerOperator`

**Purpose:** Triggers the Glue Crawler to scan the new raw partition and update the Glue Data Catalog with:
- New partition entries (`year=2026/month=05/day=01`)
- Any schema changes introduced by the upstream producer
- Column statistics for Spark's cost-based optimizer

```python
GlueCrawlerOperator(
    config={"Name": GLUE_CRAWLER_NAME},
    wait_for_completion=True,
    poll_interval=30,
)
```

The crawler **must complete before** the ETL job starts because the Glue job reads the partition list from the Data Catalog. If the crawler hasn't registered the new partition, the ETL job's `push_down_predicate` will return zero rows.

---

### Task 6: `trigger_glue_etl_job`

**Type:** `GlueJobOperator`

**Purpose:** Invokes the PySpark ETL job (`raw_to_staging_etl.py`) with all required script arguments. Waits for job completion and surfaces the run status back to Airflow.

```python
GlueJobOperator(
    job_name=GLUE_JOB_NAME,
    script_args={
        "--SOURCE_BUCKET":       RAW_BUCKET,
        "--CROSS_ACCOUNT_ROLE":  GLUE_ROLE_ARN,
        "--PARTITION_DATE":      "{{ ds }}",        # Airflow template variable
        "--job-bookmark-option": "job-bookmark-enable",
        "--enable-metrics":      "true",
        "--enable-continuous-cloudwatch-log": "true",
    },
    worker_type=GLUE_WORKER_TYPE,    # From Airflow Variable (default G.1X)
    num_workers=GLUE_NUM_WORKERS,    # From Airflow Variable (default 10)
    wait_for_completion=True,
)
```

**Airflow template variables:** `{{ ds }}` is resolved by Airflow's Jinja templating engine to the DAG execution date in `YYYY-MM-DD` format. This makes the job arguments dynamic without any Python date manipulation in the DAG.

**Glue Continuous Logging:** With `--enable-continuous-cloudwatch-log: true`, Glue streams driver and executor logs to CloudWatch in real time during job execution, rather than only after completion. This allows operators to monitor progress for long-running jobs.

---

### Task 7: `merge_staging_to_dimensional`

**Type:** `RedshiftDataOperator`

**Purpose:** Calls the Redshift stored procedure `sp_merge_events_to_dimensional` via the Redshift Data API. The Data API is **asynchronous** — the operator submits the statement and polls for completion rather than holding an open JDBC connection.

```python
RedshiftDataOperator(
    database=REDSHIFT_DATABASE,
    workgroup_name=REDSHIFT_WORKGROUP,
    sql="""
        CALL staging.sp_merge_events_to_dimensional(
            p_partition_date   := '{{ ds }}'::DATE,
            p_source_table     := 'staging.events_{{ macros.ds_format(ds, "%Y-%m-%d", "%Y%m%d") }}',
            ...
        );
    """,
    wait_for_completion=True,
    poll_interval=30,
)
```

**Why the Data API over JDBC?**

| Concern | JDBC | Data API |
|---|---|---|
| Connection persistence | Long-lived TCP connection during query | Stateless HTTP call |
| MWAA worker blocked | Yes — worker holds connection open | No — worker is released; poller checks status |
| Max query duration | Limited by JDBC timeout | Up to 24 hours |
| Credentials required | Must have DB username/password | IAM role via `redshift-serverless:GetCredentials` |
| Concurrency impact on Redshift | Each connection consumes WLM slot | Statement queued in WLM without connection overhead |

---

### Task 8: `unload_analytics_to_s3`

**Type:** `RedshiftDataOperator`

**Purpose:** Executes a Redshift `UNLOAD` command that exports pre-aggregated daily analytics data from the dimensional model back to Account A's Analytics S3 bucket.

```sql
UNLOAD (
    SELECT event_date, product_category, country_code, channel,
           COUNT(*) AS event_count, SUM(net_revenue) AS total_net_revenue, ...
    FROM dimensional.fact_events fe
    JOIN dimensional.dim_product dp ON ...
    WHERE fe.event_date = '{{ ds }}'::DATE
    GROUP BY 1, 2, 3, 4
)
TO 's3://{{ var.value.account_a_analytics_bucket }}/unload/daily_summary/year=.../...'
IAM_ROLE 'arn:aws:iam::<ACCT_A>:role/CrossAccountRedshiftRole-AccountA'
FORMAT AS PARQUET
ALLOWOVERWRITE
PARALLEL ON
MAXFILESIZE 128 MB;
```

**IAM role chain in UNLOAD:** Redshift assumes `RedshiftServerlessRole-AccountB` (its attached role), which then assumes `CrossAccountRedshiftRole-AccountA` in Account A to write to the analytics bucket. The comma-separated role ARN string in `IAM_ROLE` instructs Redshift to chain the assume-role operations.

**`ALLOWOVERWRITE`:** Makes the UNLOAD idempotent — re-running the DAG for the same date overwrites the previous output without duplicating data.

**`MAXFILESIZE 128 MB`:** Controls the size of each output Parquet file, optimising for downstream consumption by Athena and QuickSight.

---

### Task 9: `log_etl_summary`

**Type:** `PythonOperator`

**Purpose:** Emits a `DAGRunSuccess` CloudWatch metric and logs a JSON summary of the run (execution date, Glue run ID, completion timestamp). This provides the Operations team with a positive confirmation metric — alert on the *absence* of this metric rather than just on errors.

```python
cw.put_metric_data(
    Namespace="DataLake/Pipeline",
    MetricData=[{
        "MetricName": "DAGRunSuccess",
        "Dimensions": [
            {"Name": "DAGName",    "Value": "cross_account_etl"},
            {"Name": "Environment","Value": ENVIRONMENT},
        ],
        "Value": 1.0,
        "Unit": "Count",
    }]
)
```

---

### Task 10: `dag_end`

**Type:** `EmptyOperator`
**Trigger Rule:** `NONE_FAILED_MIN_ONE_SUCCESS`

**Purpose:** Terminal marker that succeeds if at least one upstream branch succeeded and none failed. This means both the `partition_not_ready` branch (no data, normal) and the full ETL branch (data processed) result in a `SUCCESS` DAG run status.

---

## 5. DAG Dependency Graph

```
dag_start
    │
    ▼
wait_for_raw_partition  ─ [S3KeySensor: reschedule, 5-min poke, 6-hr timeout]
    │
    ▼
check_partition_readiness  ─ [BranchPythonOperator: HEAD request to Account A]
    │                     │
    │ (branch A:          │ (branch B: _SUCCESS found)
    │  no _SUCCESS)       │
    ▼                     ▼
partition_not_ready    trigger_glue_crawler  ─ [GlueCrawlerOperator: schema update]
    │                         │
    │                         ▼
    │                  trigger_glue_etl_job  ─ [GlueJobOperator: PySpark G.1X x10]
    │                         │
    │                         ▼
    │                  merge_staging_to_dimensional  ─ [RedshiftDataOperator: MERGE SP]
    │                         │
    │                         ▼
    │                  unload_analytics_to_s3  ─ [RedshiftDataOperator: UNLOAD Parquet]
    │                         │
    │                         ▼
    │                  log_etl_summary  ─ [PythonOperator: CloudWatch metric]
    │                         │
    └─────────────────────────┘
                              │
                              ▼
                          dag_end  ─ [TriggerRule: NONE_FAILED_MIN_ONE_SUCCESS]
```

---

## 6. Airflow Variables Reference

All variables are resolved from Secrets Manager at DAG parse time (imported at module level):

| Variable Name | Secret Path | Description |
|---|---|---|
| `account_a_id` | `airflow/variables/account_a_id` | Account A AWS Account ID |
| `account_b_id` | `airflow/variables/account_b_id` | Account B AWS Account ID |
| `aws_region` | `airflow/variables/aws_region` | Deployment region |
| `environment` | `airflow/variables/environment` | `prod`, `staging`, or `dev` |
| `account_a_raw_bucket` | `airflow/variables/account_a_raw_bucket` | Raw S3 bucket name |
| `account_a_staging_bucket` | `airflow/variables/account_a_staging_bucket` | Staging S3 bucket name |
| `account_a_analytics_bucket` | `airflow/variables/account_a_analytics_bucket` | Analytics S3 bucket name |
| `glue_etl_job_name` | `airflow/variables/glue_etl_job_name` | Glue job name |
| `glue_worker_type` | `airflow/variables/glue_worker_type` | `G.1X`, `G.2X`, or `G.025X` |
| `glue_num_workers` | `airflow/variables/glue_num_workers` | Number of Glue workers |
| `glue_cross_account_role_arn` | `airflow/variables/glue_cross_account_role_arn` | ARN of Account A Glue cross-account role |
| `alert_email` | `airflow/variables/alert_email` | Email for failure notifications |

---

## 7. Retry and Failure Behaviour

| Failure Scenario | Airflow Response |
|---|---|
| S3KeySensor timeout (6 hours, no data) | Task marked `FAILED`; email alert sent; DAG marked `FAILED` |
| Glue crawler fails (S3 permissions error) | Retry 1 after 5 min, retry 2 after 10 min; then `FAILED` |
| Glue ETL job fails (data error) | Retry 1 after 5 min, retry 2 after 10 min; then `FAILED` |
| Glue ETL job fails (infrastructure error) | Same retry; check Glue Spark UI in CloudWatch for error |
| Redshift stored procedure fails (SQL error) | Retry 1; if same error, escalate to data engineer |
| Redshift UNLOAD fails (S3 permissions) | Retry 1; if same error, check cross-account role trust policy |
| MWAA worker OOM | Task fails; MWAA auto-restarts worker; retry succeeds |
