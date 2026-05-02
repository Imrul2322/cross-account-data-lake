"""
Cross-Account Data Lake — Historical Backfill DAG

This DAG reprocesses one or more historical date partitions when:
  - A past pipeline run failed and data was not loaded
  - Source data was corrected and needs to be re-ingested
  - New business logic requires recomputing past aggregates
  - A new table is added and requires historical population

Backfill is triggered manually (no schedule_interval). The target date range
is passed as DAG Conf parameters:

  {
    "start_date": "2026-01-01",
    "end_date":   "2026-01-31",
    "tables":     ["events"],           ← optional, defaults to all tables
    "skip_copy":  false,                ← optional, skip Redshift COPY
    "truncate":   true                  ← optional, truncate staging before COPY
  }

The DAG fans out dynamic tasks — one complete pipeline per date — using
Airflow's TaskGroup and dynamic task mapping, allowing multiple dates to
be processed in parallel (controlled by max_active_tasks).

Usage:
    1. Navigate to MWAA Airflow UI
    2. Find DAG: cross_account_backfill
    3. Click "Trigger DAG w/ config"
    4. Provide JSON conf (example above)
    5. Monitor via Graph view
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.redshift_data import RedshiftDataOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule

# ── Configuration (resolved from Secrets Manager via MWAA Secrets Backend) ───

ACCOUNT_A_ID       = Variable.get("account_a_id")
ACCOUNT_B_ID       = Variable.get("account_b_id",    default_var=os.environ.get("AWS_ACCOUNT_ID", ""))
AWS_REGION         = Variable.get("aws_region",       default_var="us-east-1")
ENVIRONMENT        = Variable.get("environment",      default_var="prod")

RAW_BUCKET         = Variable.get("account_a_raw_bucket")
STAGING_BUCKET     = Variable.get("account_a_staging_bucket")
ANALYTICS_BUCKET   = Variable.get("account_a_analytics_bucket")

GLUE_ETL_JOB       = Variable.get("glue_etl_job_name",      default_var="raw-to-staging-etl")
GLUE_COPY_JOB      = Variable.get("glue_copy_job_name",      default_var="staging-to-redshift-copy")
GLUE_CRAWLER       = Variable.get("glue_crawler_name",       default_var=f"datalake-raw-crawler-{ENVIRONMENT}")
GLUE_ROLE_ARN      = Variable.get("glue_cross_account_role_arn")
GLUE_EXTERNAL_ID   = Variable.get("glue_external_id",        default_var=f"glue-cross-account-{ENVIRONMENT}")
GLUE_WORKER_TYPE   = Variable.get("glue_worker_type",        default_var="G.1X")
GLUE_NUM_WORKERS   = int(Variable.get("glue_num_workers",    default_var="10"))

REDSHIFT_WORKGROUP = Variable.get("redshift_workgroup",      default_var="datalake-wg")
REDSHIFT_DATABASE  = Variable.get("redshift_database",       default_var="datalake")
REDSHIFT_SECRET    = Variable.get("redshift_secret_arn",     default_var="")

DEFAULT_TABLES     = ["events"]

# ── Helpers ───────────────────────────────────────────────────────────────────

def date_range(start: str, end: str) -> list[str]:
    """Return all ISO date strings between start and end inclusive."""
    start_dt = datetime.strptime(start, "%Y-%m-%d")
    end_dt   = datetime.strptime(end,   "%Y-%m-%d")
    days     = (end_dt - start_dt).days + 1
    return [(start_dt + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]


def parse_conf(conf: dict[str, Any]) -> tuple[list[str], list[str], bool, bool]:
    """Extract and validate backfill parameters from DAG run conf."""
    start  = conf.get("start_date")
    end    = conf.get("end_date", start)

    if not start:
        raise ValueError("DAG conf must include 'start_date' (YYYY-MM-DD)")

    dates  = date_range(start, end)
    tables = conf.get("tables", DEFAULT_TABLES)
    skip_copy = conf.get("skip_copy", False)
    truncate  = conf.get("truncate", True)

    if len(dates) > 90:
        raise ValueError(
            f"Backfill range spans {len(dates)} days. "
            "Split into smaller batches (max 90 days per run) to avoid DAG timeouts."
        )

    return dates, tables, skip_copy, truncate


# ── DAG Definition ────────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "retries":          1,
    "retry_delay":      timedelta(minutes=10),
    "execution_timeout": timedelta(hours=6),
}

with DAG(
    dag_id="cross_account_backfill",
    description=(
        "Manual backfill DAG — reprocesses historical date partitions through "
        "the full ETL pipeline: Glue Crawler → Glue ETL → Redshift COPY → "
        "Stored Procedure MERGE → UNLOAD to S3."
    ),
    default_args=DEFAULT_ARGS,
    schedule_interval=None,   # Manual trigger only
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=5,       # Max concurrent date partitions processing in parallel
    tags=["backfill", "datalake", "cross-account"],
    doc_md=__doc__,
) as dag:

    # ── Task: Parse Backfill Parameters ──────────────────────────────────────
    @task(task_id="parse_backfill_conf")
    def parse_backfill_conf(**context) -> dict:
        conf = context["dag_run"].conf or {}
        dates, tables, skip_copy, truncate = parse_conf(conf)

        summary = {
            "dates":      dates,
            "tables":     tables,
            "skip_copy":  skip_copy,
            "truncate":   truncate,
            "total_runs": len(dates) * len(tables),
        }
        print(f"Backfill plan: {json.dumps(summary, indent=2)}")
        return summary

    parsed_conf = parse_backfill_conf()

    # ── Task: Trigger Glue Crawler (once, before all date tasks) ─────────────
    refresh_catalog = GlueCrawlerOperator(
        task_id="refresh_data_catalog",
        config={"Name": GLUE_CRAWLER},
        aws_conn_id="aws_default",
        wait_for_completion=True,
        poll_interval=30,
        doc_md="Refreshes Data Catalog once before processing all backfill partitions.",
    )

    # ── Dynamic Task Group per (date, table) pair ─────────────────────────────
    @task(task_id="build_partition_matrix")
    def build_partition_matrix(conf: dict) -> list[dict]:
        """
        Return a flat list of (date, table) combos for dynamic task mapping.
        Airflow's dynamic task mapping expands one task instance per item.
        """
        return [
            {
                "partition_date": dt,
                "table":          tbl,
                "skip_copy":      conf["skip_copy"],
                "truncate":       conf["truncate"],
            }
            for dt  in conf["dates"]
            for tbl in conf["tables"]
        ]

    partition_matrix = build_partition_matrix(parsed_conf)

    # ── Dynamic Glue ETL Tasks ────────────────────────────────────────────────
    @task(task_id="run_glue_etl")
    def run_glue_etl(partition: dict, **context) -> str:
        """
        Trigger the raw-to-staging ETL Glue job for a specific (date, table).
        Returns the Glue job run ID for downstream XCom reference.
        """
        import boto3

        glue = boto3.client("glue")
        resp = glue.start_job_run(
            JobName=GLUE_ETL_JOB,
            Arguments={
                "--SOURCE_BUCKET":      RAW_BUCKET,
                "--TARGET_BUCKET":      STAGING_BUCKET,
                "--CROSS_ACCOUNT_ROLE": GLUE_ROLE_ARN,
                "--EXTERNAL_ID":        GLUE_EXTERNAL_ID,
                "--SOURCE_DATABASE":    "datalake_raw",
                "--TARGET_DATABASE":    "datalake_staging",
                "--SOURCE_TABLE":       partition["table"],
                "--PARTITION_DATE":     partition["partition_date"],
                "--ENABLE_BOOKMARKS":   "false",  # Backfill always reprocesses full partition
                "--job-bookmark-option": "job-bookmark-disable",
            },
            WorkerType=GLUE_WORKER_TYPE,
            NumberOfWorkers=GLUE_NUM_WORKERS,
        )
        run_id = resp["JobRunId"]

        # Poll until completion
        import time
        while True:
            status_resp = glue.get_job_run(JobName=GLUE_ETL_JOB, RunId=run_id)
            state = status_resp["JobRun"]["JobRunState"]
            if state in ("SUCCEEDED",):
                print(f"Glue ETL {run_id} completed: {partition['partition_date']}")
                return run_id
            if state in ("FAILED", "ERROR", "TIMEOUT", "STOPPED"):
                error = status_resp["JobRun"].get("ErrorMessage", "Unknown")
                raise RuntimeError(f"Glue ETL failed for {partition}: {error}")
            print(f"  Glue run {run_id} state: {state} — waiting 30s")
            time.sleep(30)

    # ── Dynamic Redshift COPY Tasks ───────────────────────────────────────────
    @task(task_id="run_redshift_copy")
    def run_redshift_copy(partition: dict, glue_run_id: str) -> None:
        """Trigger the Redshift COPY job (skipped when skip_copy=True)."""
        if partition["skip_copy"]:
            print(f"skip_copy=True — skipping COPY for {partition['partition_date']}")
            return

        import boto3, time

        glue = boto3.client("glue")
        resp = glue.start_job_run(
            JobName="staging-to-redshift-copy",
            Arguments={
                "--STAGING_BUCKET":      STAGING_BUCKET,
                "--CROSS_ACCOUNT_ROLE":  GLUE_ROLE_ARN,
                "--EXTERNAL_ID":         GLUE_EXTERNAL_ID,
                "--REDSHIFT_SECRET_ARN": REDSHIFT_SECRET,
                "--REDSHIFT_WORKGROUP":  REDSHIFT_WORKGROUP,
                "--REDSHIFT_DATABASE":   REDSHIFT_DATABASE,
                "--SOURCE_TABLE":        partition["table"],
                "--PARTITION_DATE":      partition["partition_date"],
                "--TRUNCATE_TARGET":     str(partition["truncate"]).lower(),
            },
            WorkerType="G.1X",
            NumberOfWorkers=2,
        )
        run_id = resp["JobRunId"]
        while True:
            s = glue.get_job_run(JobName="staging-to-redshift-copy", RunId=run_id)
            state = s["JobRun"]["JobRunState"]
            if state == "SUCCEEDED":
                return
            if state in ("FAILED", "ERROR", "TIMEOUT"):
                raise RuntimeError(f"COPY job failed: {s['JobRun'].get('ErrorMessage')}")
            time.sleep(20)

    # ── Dynamic Redshift Merge Tasks ──────────────────────────────────────────
    @task(task_id="run_redshift_merge")
    def run_redshift_merge(partition: dict) -> None:
        """Execute the stored procedure MERGE for the given partition date."""
        import boto3, time

        rdclient = boto3.client("redshift-data")
        date_str  = partition["partition_date"]
        table     = partition["table"]
        date_sfx  = date_str.replace("-", "")

        resp = rdclient.execute_statement(
            WorkgroupName=REDSHIFT_WORKGROUP,
            Database=REDSHIFT_DATABASE,
            Sql=f"""
                CALL staging.sp_merge_events_to_dimensional(
                    p_partition_date    := '{date_str}'::DATE,
                    p_source_table      := 'staging.{table}_{date_sfx}',
                    p_target_fact       := 'dimensional.fact_events',
                    p_target_dim_user   := 'dimensional.dim_user',
                    p_target_dim_product:= 'dimensional.dim_product'
                );
            """,
        )
        stmt_id = resp["Id"]

        while True:
            desc = rdclient.describe_statement(Id=stmt_id)
            if desc["Status"] == "FINISHED":
                print(f"MERGE complete for {date_str}")
                return
            if desc["Status"] in ("FAILED", "ABORTED"):
                raise RuntimeError(f"MERGE failed for {date_str}: {desc.get('Error')}")
            time.sleep(15)

    # ── Dynamic UNLOAD Tasks ──────────────────────────────────────────────────
    @task(task_id="run_unload")
    def run_unload(partition: dict) -> None:
        """UNLOAD aggregated report for the partition date back to Account A S3."""
        import boto3, time

        rdclient = boto3.client("redshift-data")
        date_str  = partition["partition_date"]
        year, month, day = date_str.split("-")

        resp = rdclient.execute_statement(
            WorkgroupName=REDSHIFT_WORKGROUP,
            Database=REDSHIFT_DATABASE,
            Sql=f"""
                UNLOAD (
                    SELECT fe.event_date, dp.product_category,
                           du.country_code, du.channel,
                           COUNT(*) AS event_count,
                           SUM(fe.net_revenue) AS total_net_revenue
                    FROM dimensional.fact_events fe
                    JOIN dimensional.dim_product dp ON fe.product_key = dp.product_key AND dp.is_current
                    JOIN dimensional.dim_user    du ON fe.user_key    = du.user_key    AND du.is_current
                    WHERE fe.event_date = '{date_str}'::DATE
                    GROUP BY 1, 2, 3, 4
                )
                TO 's3://{ANALYTICS_BUCKET}/unload/daily_summary/year={year}/month={month}/day={day}/'
                IAM_ROLE 'arn:aws:iam::{ACCOUNT_B_ID}:role/RedshiftServerlessRole-AccountB,
                          arn:aws:iam::{ACCOUNT_A_ID}:role/CrossAccountRedshiftRole-AccountA'
                FORMAT AS PARQUET ALLOWOVERWRITE PARALLEL ON MAXFILESIZE 128 MB;
            """,
        )
        stmt_id = resp["Id"]
        while True:
            desc = rdclient.describe_statement(Id=stmt_id)
            if desc["Status"] == "FINISHED":
                return
            if desc["Status"] in ("FAILED", "ABORTED"):
                raise RuntimeError(f"UNLOAD failed for {date_str}: {desc.get('Error')}")
            time.sleep(15)

    # ── Summary Task ──────────────────────────────────────────────────────────
    @task(task_id="backfill_complete", trigger_rule=TriggerRule.ALL_DONE)
    def backfill_complete(conf: dict, **context) -> None:
        import boto3

        cw = boto3.client("cloudwatch")
        cw.put_metric_data(
            Namespace="DataLake/Pipeline",
            MetricData=[{
                "MetricName": "BackfillComplete",
                "Dimensions": [{"Name": "Environment", "Value": ENVIRONMENT}],
                "Value": float(conf.get("total_runs", 0)),
                "Unit": "Count",
            }],
        )
        print(f"Backfill finished. Processed {conf.get('total_runs', 0)} partitions.")

    # ── Wire the pipeline ─────────────────────────────────────────────────────
    # Dynamic task mapping: each item in partition_matrix spawns its own
    # task instance running through the full pipeline independently.

    glue_runs  = run_glue_etl.expand(partition=partition_matrix)
    copy_runs  = run_redshift_copy.expand_kwargs(
        dict(partition=partition_matrix, glue_run_id=glue_runs)
    )
    merge_runs = run_redshift_merge.expand(partition=partition_matrix)
    unload_runs = run_unload.expand(partition=partition_matrix)
    summary    = backfill_complete(parsed_conf)

    parsed_conf >> refresh_catalog >> partition_matrix
    partition_matrix >> glue_runs >> copy_runs >> merge_runs >> unload_runs >> summary
