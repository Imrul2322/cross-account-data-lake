"""
Cross-Account Serverless Data Lake — Master ETL DAG

Pipeline stages (sequential):
  1. S3KeySensor        — Poll Account A raw bucket for incremental partition arrival
  2. GlueCrawlerOperator — Update Glue Data Catalog with new schema/partition metadata
  3. GlueJobOperator    — Trigger PySpark ETL (raw → staging) in Account B Glue
  4. RedshiftDataOperator — Execute stored procedure: MERGE staging → dimensional tables
  5. RedshiftToS3Operator — UNLOAD aggregated reports back to Account A analytics bucket

Secrets resolution:
  Airflow connections and variables are resolved from AWS Secrets Manager via
  the SecretsManagerBackend configured in the MWAA environment. No credentials
  are hard-coded in this DAG.

Cross-account credential flow:
  The Glue job assumes CrossAccountGlueRole-AccountA via sts:AssumeRole at
  runtime. MWAA tasks that require Account A S3 access use boto3 with assumed
  credentials fetched from the MWAAExecutionRole's AssumeRole permission.
"""

from __future__ import annotations

import os
import json
import logging
from datetime import datetime, timedelta, timezone
from functools import wraps
from typing import Any

import boto3
from botocore.exceptions import ClientError

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.redshift_data import RedshiftDataOperator
from airflow.providers.amazon.aws.operators.redshift_sql import RedshiftSQLOperator
from airflow.providers.amazon.aws.transfers.redshift_to_s3 import RedshiftToS3Operator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.dates import days_ago

log = logging.getLogger(__name__)

# ── DAG-level Configuration ───────────────────────────────────────────────────
# All mutable configuration is sourced from Airflow Variables (resolved from
# Secrets Manager) so operators can be reconfigured without code changes.

ACCOUNT_A_ID         = Variable.get("account_a_id")
ACCOUNT_B_ID         = Variable.get("account_b_id", default_var=os.environ.get("AWS_ACCOUNT_ID", ""))
AWS_REGION           = Variable.get("aws_region", default_var="us-east-1")
ENVIRONMENT          = Variable.get("environment", default_var="prod")

# S3 paths — Account A (resolved from Secrets Manager via airflow/variables/*)
RAW_BUCKET           = Variable.get("account_a_raw_bucket")
STAGING_BUCKET       = Variable.get("account_a_staging_bucket")
ANALYTICS_BUCKET     = Variable.get("account_a_analytics_bucket")

# Glue configuration
GLUE_JOB_NAME        = Variable.get("glue_etl_job_name", default_var="raw-to-staging-etl")
GLUE_CRAWLER_NAME    = Variable.get("glue_crawler_name",  default_var="datalake-raw-crawler")
GLUE_ROLE_ARN        = Variable.get("glue_cross_account_role_arn")
GLUE_EXTERNAL_ID     = Variable.get("glue_external_id",   default_var=f"glue-cross-account-{ENVIRONMENT}")
SOURCE_DATABASE      = Variable.get("source_database",    default_var="datalake_raw")
TARGET_DATABASE      = Variable.get("target_database",    default_var="datalake_staging")
SOURCE_TABLE         = Variable.get("source_table",       default_var="events")

# Redshift configuration
REDSHIFT_WORKGROUP   = Variable.get("redshift_workgroup",  default_var="datalake-wg")
REDSHIFT_DATABASE    = Variable.get("redshift_database",   default_var="datalake")
REDSHIFT_CONN_ID     = "redshift_default"  # Resolved from airflow/connections/redshift_default

# Glue worker configuration per DPU tier
GLUE_WORKER_TYPE     = Variable.get("glue_worker_type", default_var="G.1X")
GLUE_NUM_WORKERS     = int(Variable.get("glue_num_workers", default_var="10"))

# S3 sensor prefix pattern (Hive-style)
SENSOR_KEY_PATTERN   = (
    "raw/{table}/year={{{{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}}}"
    "/month={{{{ macros.ds_format(ds, '%Y-%m-%d', '%m') }}}}"
    "/day={{{{ macros.ds_format(ds, '%Y-%m-%d', '%d') }}}}/_SUCCESS"
).format(table=SOURCE_TABLE)

# ── Default Task Arguments ────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email":            [Variable.get("alert_email", default_var="data-alerts@company.com")],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay":  timedelta(minutes=30),
    "execution_timeout": timedelta(hours=4),
}

# ── Helper: Cross-Account Boto3 Session ──────────────────────────────────────

def get_cross_account_session(role_arn: str, external_id: str, session_name: str) -> boto3.Session:
    """Assume an Account A role and return a scoped boto3 Session."""
    sts = boto3.client("sts", region_name=AWS_REGION)
    creds = sts.assume_role(
        RoleArn=role_arn,
        RoleSessionName=session_name,
        ExternalId=external_id,
        DurationSeconds=3600,
    )["Credentials"]
    return boto3.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
        region_name=AWS_REGION,
    )

# ── Callable: Validate Partition Readiness ────────────────────────────────────

def validate_partition_readiness(**context) -> str:
    """
    Branch logic: check whether the raw partition already has a SUCCESS marker.
    Returns task_id of the next branch to follow.
    """
    execution_date = context["ds"]
    year, month, day = execution_date.split("-")
    mwaa_role_arn = f"arn:aws:iam::{ACCOUNT_A_ID}:role/CrossAccountMWAARole-AccountA"

    session = get_cross_account_session(
        role_arn=mwaa_role_arn,
        external_id=f"mwaa-cross-account-{ENVIRONMENT}",
        session_name=f"mwaa-validate-{execution_date}",
    )
    s3 = session.client("s3")

    success_key = (
        f"raw/{SOURCE_TABLE}/year={year}/month={month}/day={day}/_SUCCESS"
    )

    try:
        s3.head_object(Bucket=RAW_BUCKET, Key=success_key)
        log.info("Partition SUCCESS marker found: %s/%s", RAW_BUCKET, success_key)
        return "trigger_glue_crawler"
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            log.warning("No SUCCESS marker for partition %s — skipping downstream tasks", execution_date)
            return "partition_not_ready"
        raise

# ── Callable: Log ETL Summary ─────────────────────────────────────────────────

def log_etl_summary(**context) -> None:
    """Push ETL run summary to XCom and emit a CloudWatch metric."""
    ti = context["ti"]
    glue_run_id = ti.xcom_pull(task_ids="trigger_glue_etl_job", key="return_value")

    summary = {
        "dag_run_id":       context["run_id"],
        "execution_date":   context["ds"],
        "glue_job_run_id":  glue_run_id,
        "status":           "SUCCESS",
        "completed_at":     datetime.now(timezone.utc).isoformat(),
    }
    log.info("ETL Summary: %s", json.dumps(summary, indent=2))

    cw = boto3.client("cloudwatch", region_name=AWS_REGION)
    cw.put_metric_data(
        Namespace="DataLake/Pipeline",
        MetricData=[{
            "MetricName": "DAGRunSuccess",
            "Dimensions": [
                {"Name": "DAGName",   "Value": "cross_account_etl"},
                {"Name": "Environment","Value": ENVIRONMENT},
            ],
            "Value": 1.0,
            "Unit": "Count",
        }]
    )

# ── DAG Definition ────────────────────────────────────────────────────────────

with DAG(
    dag_id="cross_account_serverless_etl",
    description=(
        "Cross-account Data Lake ETL: Account A raw S3 → Glue PySpark → "
        "Redshift Serverless dimensional tables → Account A analytics S3"
    ),
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",   # 02:00 UTC daily — after upstream ELT lands
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,               # Prevent concurrent runs from racing on partitions
    tags=["datalake", "cross-account", "glue", "redshift", "mwaa"],
    doc_md=__doc__,
    params={
        "partition_date": "{{ ds }}",
        "source_table":   SOURCE_TABLE,
    },
) as dag:

    # ── Task 0: DAG Start Marker ──────────────────────────────────────────────
    dag_start = EmptyOperator(task_id="dag_start")

    # ── Task 1a: S3 Key Sensor ────────────────────────────────────────────────
    # Polls Account A's raw bucket for the Hive-partitioned SUCCESS marker.
    # The sensor uses MWAA's IAM role; the bucket policy in Account A allows
    # the MWAAExecutionRole to list/get objects on the raw bucket.
    wait_for_raw_partition = S3KeySensor(
        task_id="wait_for_raw_partition",
        bucket_name=RAW_BUCKET,
        bucket_key=(
            f"raw/{SOURCE_TABLE}/"
            "year={{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}/"
            "month={{ macros.ds_format(ds, '%Y-%m-%d', '%m') }}/"
            "day={{ macros.ds_format(ds, '%Y-%m-%d', '%d') }}/"
            "_SUCCESS"
        ),
        aws_conn_id="aws_default",
        wildcard_match=False,
        poke_interval=300,           # Poll every 5 minutes
        timeout=60 * 60 * 6,         # Give up after 6 hours (missed SLA)
        mode="reschedule",           # Release the worker slot between pokes
        soft_fail=False,
        doc_md=(
            "Polls the Account A raw S3 bucket for a Hive-style partition "
            "SUCCESS marker. Uses `reschedule` mode to avoid holding a "
            "worker slot during the poke interval."
        ),
    )

    # ── Task 1b: Branch — Validate Partition ─────────────────────────────────
    check_partition = BranchPythonOperator(
        task_id="check_partition_readiness",
        python_callable=validate_partition_readiness,
        provide_context=True,
    )

    partition_not_ready = EmptyOperator(
        task_id="partition_not_ready",
        doc_md="Skip branch — raw partition has no SUCCESS marker; DAG exits cleanly.",
    )

    # ── Task 2: Glue Crawler ──────────────────────────────────────────────────
    # Infers any schema changes and registers new Hive partitions in the
    # Glue Data Catalog before the ETL job reads from it.
    trigger_glue_crawler = GlueCrawlerOperator(
        task_id="trigger_glue_crawler",
        config={"Name": GLUE_CRAWLER_NAME},
        aws_conn_id="aws_default",
        wait_for_completion=True,
        poll_interval=30,
        doc_md=(
            "Triggers the Glue Crawler on the raw S3 prefix to update the "
            "Data Catalog with new partition metadata and any upstream schema "
            "evolution. Must complete before the ETL job reads catalog metadata."
        ),
    )

    # ── Task 3: Glue ETL Job ──────────────────────────────────────────────────
    # Invokes the PySpark raw_to_staging_etl.py job. Worker type is driven by
    # the GLUE_WORKER_TYPE variable:
    #   G.2X  → memory-bound (large joins, window functions)
    #   G.1X  → compute-bound (column transforms, row filtering)
    #   G.025X → streaming micro-batch (continuous CDC pipelines)
    trigger_glue_etl_job = GlueJobOperator(
        task_id="trigger_glue_etl_job",
        job_name=GLUE_JOB_NAME,
        script_args={
            "--SOURCE_BUCKET":      RAW_BUCKET,
            "--TARGET_BUCKET":      STAGING_BUCKET,
            "--CROSS_ACCOUNT_ROLE": GLUE_ROLE_ARN,
            "--EXTERNAL_ID":        GLUE_EXTERNAL_ID,
            "--SOURCE_DATABASE":    SOURCE_DATABASE,
            "--TARGET_DATABASE":    TARGET_DATABASE,
            "--SOURCE_TABLE":       SOURCE_TABLE,
            "--PARTITION_DATE":     "{{ ds }}",
            "--ENABLE_BOOKMARKS":   "true",
            "--job-bookmark-option": "job-bookmark-enable",
            "--enable-metrics":     "true",
            "--enable-spark-ui":    "true",
            "--spark-event-logs-path": f"s3://aws-glue-assets-{ACCOUNT_B_ID}-{AWS_REGION}/sparkHistoryLogs/",
            "--enable-continuous-cloudwatch-log": "true",
            "--enable-continuous-log-filter":    "true",
        },
        num_of_dpus=None,
        worker_type=GLUE_WORKER_TYPE,
        num_workers=GLUE_NUM_WORKERS,
        aws_conn_id="aws_default",
        wait_for_completion=True,
        verbose=True,
        doc_md=(
            f"Executes the PySpark ETL job with worker type {GLUE_WORKER_TYPE}. "
            "The job assumes CrossAccountGlueRole-AccountA via STS at runtime "
            "to read from Account A's raw bucket and write to staging."
        ),
    )

    # ── Task 4: Redshift Stored Procedure ─────────────────────────────────────
    # Executes the MERGE stored procedure that upserts staged data into the
    # Kimball-style dimensional model. The Redshift Data API is used so MWAA
    # never holds an open JDBC connection — the API call is async and polled.
    merge_staging_to_dimensional = RedshiftDataOperator(
        task_id="merge_staging_to_dimensional",
        database=REDSHIFT_DATABASE,
        workgroup_name=REDSHIFT_WORKGROUP,
        sql="""
            CALL staging.sp_merge_events_to_dimensional(
                p_partition_date   := '{{ ds }}',
                p_source_table     := 'staging.events_{{ macros.ds_format(ds, "%Y-%m-%d", "%Y%m%d") }}',
                p_target_fact      := 'dimensional.fact_events',
                p_target_dim_user  := 'dimensional.dim_user',
                p_target_dim_product := 'dimensional.dim_product'
            );
        """,
        aws_conn_id="aws_default",
        wait_for_completion=True,
        poll_interval=30,
        doc_md=(
            "Invokes the Redshift stored procedure via the Data API (async, "
            "no persistent JDBC connection). The procedure performs an "
            "INSERT...ON CONFLICT DO UPDATE MERGE pattern to upsert staged "
            "events into fact and dimension tables."
        ),
    )

    # ── Task 5: Redshift UNLOAD to Account A Analytics Bucket ────────────────
    # Unloads pre-aggregated daily summary to the Account A analytics bucket
    # so downstream BI tools (QuickSight, Tableau) consume curated Parquet.
    # Redshift Serverless assumes CrossAccountRedshiftRole-AccountA for S3 write.
    unload_analytics_to_s3 = RedshiftDataOperator(
        task_id="unload_analytics_to_s3",
        database=REDSHIFT_DATABASE,
        workgroup_name=REDSHIFT_WORKGROUP,
        sql="""
            UNLOAD (
                SELECT
                    fe.event_date,
                    dp.product_category,
                    du.country_code,
                    du.channel,
                    COUNT(*)                    AS event_count,
                    SUM(fe.gross_revenue)       AS total_gross_revenue,
                    SUM(fe.net_revenue)         AS total_net_revenue,
                    AVG(fe.net_revenue)         AS avg_order_value,
                    SUM(CASE WHEN fe.is_fraud_flag THEN 1 ELSE 0 END) AS fraud_event_count,
                    CURRENT_TIMESTAMP           AS report_generated_at
                FROM dimensional.fact_events fe
                JOIN dimensional.dim_product dp ON fe.product_key = dp.product_key
                JOIN dimensional.dim_user    du ON fe.user_key    = du.user_key
                WHERE fe.event_date = '{{ ds }}'::DATE
                GROUP BY 1, 2, 3, 4
                ORDER BY 1, 2
            )
            TO 's3://{{ var.value.account_a_analytics_bucket }}/unload/daily_summary/year={{ macros.ds_format(ds, "%Y-%m-%d", "%Y") }}/month={{ macros.ds_format(ds, "%Y-%m-%d", "%m") }}/day={{ macros.ds_format(ds, "%Y-%m-%d", "%d") }}/'
            IAM_ROLE 'arn:aws:iam::{{ var.value.account_a_id }}:role/CrossAccountRedshiftRole-AccountA'
            FORMAT AS PARQUET
            ALLOWOVERWRITE
            PARALLEL ON
            MAXFILESIZE 128 MB;
        """,
        aws_conn_id="aws_default",
        wait_for_completion=True,
        poll_interval=30,
        doc_md=(
            "UNLOADs the daily aggregated analytics report from Redshift "
            "Serverless to Account A's central analytics S3 bucket. Uses "
            "the IAM_ROLE chain to assume CrossAccountRedshiftRole-AccountA "
            "at query time without embedding credentials."
        ),
    )

    # ── Task 6: ETL Summary ───────────────────────────────────────────────────
    log_summary = PythonOperator(
        task_id="log_etl_summary",
        python_callable=log_etl_summary,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── Task 7: DAG End Marker ────────────────────────────────────────────────
    dag_end = EmptyOperator(
        task_id="dag_end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Dependency Graph ──────────────────────────────────────────────────────
    #
    #  dag_start
    #      │
    #  wait_for_raw_partition   (S3KeySensor — reschedule mode)
    #      │
    #  check_partition_readiness  (BranchPythonOperator)
    #      │                  │
    #  partition_not_ready   trigger_glue_crawler
    #      │                       │
    #      │                 trigger_glue_etl_job
    #      │                       │
    #      │              merge_staging_to_dimensional
    #      │                       │
    #      │               unload_analytics_to_s3
    #      │                       │
    #      │                  log_etl_summary
    #      │                       │
    #      └──────────────────► dag_end

    dag_start >> wait_for_raw_partition >> check_partition

    check_partition >> partition_not_ready >> dag_end
    check_partition >> trigger_glue_crawler

    (trigger_glue_crawler
        >> trigger_glue_etl_job
        >> merge_staging_to_dimensional
        >> unload_analytics_to_s3
        >> log_summary
        >> dag_end)
