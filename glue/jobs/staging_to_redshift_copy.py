"""
AWS Glue PySpark ETL — Staging → Redshift Serverless COPY job.

This is the second ETL stage. It reads validated Parquet files from the
Account A staging S3 bucket and bulk-loads them into Redshift Serverless
staging tables using the highly-parallelised COPY command — the fastest
possible ingestion path into Redshift.

Pipeline position:
  raw_to_staging_etl.py  →  THIS JOB  →  sp_merge_events_to_dimensional (SQL)

Design rationale for a separate COPY job vs. JDBC write from Spark:
  - Redshift COPY reads directly from S3 in parallel across all compute slices
  - JDBC inserts are single-threaded bottlenecks for large volumes
  - COPY supports full transaction semantics: the entire load is atomic
  - COPY honours Redshift distribution keys and sort keys on ingestion
  - COPY can load compressed Parquet natively, preserving schema metadata

Job arguments:
  --STAGING_BUCKET         : Account A staging S3 bucket name
  --CROSS_ACCOUNT_ROLE     : ARN of CrossAccountGlueRole-AccountA (for S3 access)
  --EXTERNAL_ID            : STS ExternalId for role assumption
  --REDSHIFT_SECRET_ARN    : Secrets Manager ARN for Redshift ETL user credentials
  --REDSHIFT_WORKGROUP     : Redshift Serverless workgroup name
  --REDSHIFT_DATABASE      : Target Redshift database
  --SOURCE_TABLE           : Table name (e.g. events)
  --PARTITION_DATE         : ISO date string YYYY-MM-DD
  --TARGET_SCHEMA          : Redshift staging schema (default: staging)
  --TRUNCATE_TARGET        : "true" / "false" — truncate before load (default: true)
"""

import sys
import json
import time
import logging
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

# ── Argument Parsing ──────────────────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "STAGING_BUCKET",
    "CROSS_ACCOUNT_ROLE",
    "EXTERNAL_ID",
    "REDSHIFT_SECRET_ARN",
    "REDSHIFT_WORKGROUP",
    "REDSHIFT_DATABASE",
    "SOURCE_TABLE",
    "PARTITION_DATE",
])

JOB_NAME           = args["JOB_NAME"]
STAGING_BUCKET     = args["STAGING_BUCKET"]
CROSS_ACCOUNT_ROLE = args["CROSS_ACCOUNT_ROLE"]
EXTERNAL_ID        = args["EXTERNAL_ID"]
SECRET_ARN         = args["REDSHIFT_SECRET_ARN"]
WORKGROUP          = args["REDSHIFT_WORKGROUP"]
DATABASE           = args["REDSHIFT_DATABASE"]
SOURCE_TABLE       = args["SOURCE_TABLE"]
PARTITION_DATE     = args["PARTITION_DATE"]
TARGET_SCHEMA      = args.get("TARGET_SCHEMA", "staging")
TRUNCATE_TARGET    = args.get("TRUNCATE_TARGET", "true").lower() == "true"

partition_dt = datetime.strptime(PARTITION_DATE, "%Y-%m-%d")
YEAR  = partition_dt.strftime("%Y")
MONTH = partition_dt.strftime("%m")
DAY   = partition_dt.strftime("%d")
DATE_SUFFIX = f"{YEAR}{MONTH}{DAY}"

# Hive-partitioned staging path
STAGING_S3_PATH = (
    f"s3://{STAGING_BUCKET}/staging/{SOURCE_TABLE}/"
    f"year={YEAR}/month={MONTH}/day={DAY}/"
)

# Target Redshift table — date-suffixed for partition isolation
TARGET_TABLE = f"{TARGET_SCHEMA}.{SOURCE_TABLE}_{DATE_SUFFIX}"

# ── Spark / Glue Initialisation ───────────────────────────────────────────────

sc          = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(JOB_NAME, args)

# ── Helper: Cross-Account STS ─────────────────────────────────────────────────

def assume_cross_account_role(role_arn: str, external_id: str, session_name: str) -> dict:
    sts = boto3.client("sts")
    resp = sts.assume_role(
        RoleArn=role_arn,
        RoleSessionName=session_name,
        ExternalId=external_id,
        DurationSeconds=3600,
    )
    return resp["Credentials"]


credentials = assume_cross_account_role(
    role_arn=CROSS_ACCOUNT_ROLE,
    external_id=EXTERNAL_ID,
    session_name=f"glue-copy-{SOURCE_TABLE}-{PARTITION_DATE}",
)

# ── Helper: Secrets Manager ───────────────────────────────────────────────────

def get_redshift_secret(secret_arn: str) -> dict:
    sm = boto3.client("secretsmanager")
    resp = sm.get_secret_value(SecretId=secret_arn)
    return json.loads(resp["SecretString"])


secret = get_redshift_secret(SECRET_ARN)
REDSHIFT_HOST = secret["host"]
REDSHIFT_PORT = int(secret["port"])
REDSHIFT_USER = secret["username"]
REDSHIFT_PASS = secret["password"]

# ── Helper: Redshift Data API ─────────────────────────────────────────────────

rdclient = boto3.client("redshift-data")


def execute_sql(sql: str, wait: bool = True, timeout_seconds: int = 1800) -> str:
    """
    Submit a SQL statement to Redshift via the Data API and optionally
    poll until completion. Returns the statement ID.
    """
    resp = rdclient.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        Sql=sql,
        WithEvent=False,
    )
    statement_id = resp["Id"]
    log.info("Submitted statement %s", statement_id)

    if not wait:
        return statement_id

    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        desc = rdclient.describe_statement(Id=statement_id)
        status = desc["Status"]
        if status == "FINISHED":
            log.info("Statement %s finished. Rows: %s", statement_id, desc.get("ResultRows", "N/A"))
            return statement_id
        if status in ("FAILED", "ABORTED"):
            error = desc.get("Error", "Unknown error")
            raise RuntimeError(f"Redshift statement {statement_id} {status}: {error}")
        log.info("Statement %s status: %s — waiting 15s", statement_id, status)
        time.sleep(15)

    raise TimeoutError(f"Statement {statement_id} did not finish within {timeout_seconds}s")


# ── Step 1: Validate Staging Data Exists ─────────────────────────────────────

s3_session = boto3.Session(
    aws_access_key_id=credentials["AccessKeyId"],
    aws_secret_access_key=credentials["SecretAccessKey"],
    aws_session_token=credentials["SessionToken"],
)
s3 = s3_session.client("s3")

paginator = s3.get_paginator("list_objects_v2")
pages = paginator.paginate(Bucket=STAGING_BUCKET, Prefix=f"staging/{SOURCE_TABLE}/year={YEAR}/month={MONTH}/day={DAY}/")
parquet_files = [
    obj["Key"]
    for page in pages
    for obj in page.get("Contents", [])
    if obj["Key"].endswith(".parquet") or obj["Key"].endswith(".snappy.parquet")
]

if not parquet_files:
    raise FileNotFoundError(
        f"No Parquet files found at {STAGING_S3_PATH}. "
        "Ensure raw_to_staging_etl completed successfully before running this job."
    )

log.info("Found %d Parquet files at %s", len(parquet_files), STAGING_S3_PATH)

# ── Step 2: Infer Schema from Staging Parquet ─────────────────────────────────
# Read one file to obtain the schema — used to CREATE the staging table in Redshift.

sample_path = f"s3a://{STAGING_BUCKET}/staging/{SOURCE_TABLE}/year={YEAR}/month={MONTH}/day={DAY}/"

hadoop_conf = sc._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.access.key",        credentials["AccessKeyId"])
hadoop_conf.set("fs.s3a.secret.key",        credentials["SecretAccessKey"])
hadoop_conf.set("fs.s3a.session.token",     credentials["SessionToken"])
hadoop_conf.set("fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
hadoop_conf.set("fs.s3a.path.style.access", "true")

sample_df = spark.read.parquet(sample_path)
record_count = sample_df.count()
log.info("Staging record count: %d", record_count)

# ── Step 3: Map Spark Types to Redshift DDL ───────────────────────────────────

SPARK_TO_REDSHIFT_TYPES = {
    "StringType":    "VARCHAR(65535)",
    "LongType":      "BIGINT",
    "IntegerType":   "INTEGER",
    "DoubleType":    "DOUBLE PRECISION",
    "FloatType":     "REAL",
    "BooleanType":   "BOOLEAN",
    "TimestampType": "TIMESTAMP",
    "DateType":      "DATE",
    "DecimalType":   "DECIMAL",
    "ShortType":     "SMALLINT",
    "ByteType":      "SMALLINT",
}

def spark_field_to_redshift(field) -> str:
    type_name = type(field.dataType).__name__
    if type_name == "DecimalType":
        dt = field.dataType
        return f"DECIMAL({dt.precision},{dt.scale})"
    rs_type = SPARK_TO_REDSHIFT_TYPES.get(type_name, "VARCHAR(65535)")
    nullable = "" if field.nullable else "NOT NULL"
    return f'"{field.name}" {rs_type} {nullable}'.strip()

column_defs = ",\n    ".join(
    spark_field_to_redshift(f)
    for f in sample_df.schema.fields
    # Exclude Hive partition columns — they are path metadata, not data columns
    if f.name not in ("year", "month", "day")
)

# ── Step 4: Create Target Staging Table ───────────────────────────────────────

create_table_sql = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    {column_defs}
)
DISTSTYLE AUTO
SORTKEY AUTO
ENCODE AUTO;
"""

log.info("Creating target table: %s", TARGET_TABLE)
execute_sql(create_table_sql)

# ── Step 5: Truncate If Requested (Idempotent Re-runs) ───────────────────────

if TRUNCATE_TARGET:
    log.info("Truncating %s before COPY (TRUNCATE_TARGET=true)", TARGET_TABLE)
    execute_sql(f"TRUNCATE {TARGET_TABLE};")

# ── Step 6: Redshift COPY from S3 ────────────────────────────────────────────
# The COPY command is Redshift's highest-throughput ingestion path.
# It distributes the S3 read across all Redshift compute slices in parallel.
#
# IAM role chain:
#   RedshiftServerlessRole-AccountB  →  CrossAccountGlueRole-AccountA
# This grants Redshift temporary access to Account A staging bucket.
#
# COPY options explained:
#   FORMAT AS PARQUET     : Native Parquet reader — no intermediate format conversion
#   SERIALIZETOJSON       : Maps Parquet nested types to Redshift SUPER columns
#   ACCEPTINVCHARS        : Replace invalid UTF-8 characters rather than failing
#   TIMEFORMAT AS 'auto'  : Auto-detect timestamp formats including ISO 8601

ACCOUNT_B_ID = boto3.client("sts").get_caller_identity()["Account"]
ACCOUNT_A_ID = CROSS_ACCOUNT_ROLE.split(":")[4]

COPY_SQL = f"""
COPY {TARGET_TABLE}
FROM '{STAGING_S3_PATH}'
IAM_ROLE 'arn:aws:iam::{ACCOUNT_B_ID}:role/RedshiftServerlessRole-AccountB,
          arn:aws:iam::{ACCOUNT_A_ID}:role/CrossAccountGlueRole-AccountA'
FORMAT AS PARQUET
SERIALIZETOJSON
ACCEPTINVCHARS
BLANKSASNULL
EMPTYASNULL
TIMEFORMAT AS 'auto'
STATUPDATE OFF
COMPUPDATE OFF;
"""

log.info("Executing COPY into %s from %s", TARGET_TABLE, STAGING_S3_PATH)
copy_start = datetime.now(timezone.utc)
execute_sql(COPY_SQL, timeout_seconds=3600)
copy_duration = (datetime.now(timezone.utc) - copy_start).seconds
log.info("COPY completed in %ds", copy_duration)

# ── Step 7: Verify Row Count ──────────────────────────────────────────────────

verify_stmt = execute_sql(
    f"SELECT COUNT(*) AS loaded_count FROM {TARGET_TABLE};",
    wait=True,
)
result = rdclient.get_statement_result(Id=verify_stmt)
loaded_count = int(result["Records"][0][0]["longValue"])

log.info("Verified row count in %s: %d (staged: %d)", TARGET_TABLE, loaded_count, record_count)

if loaded_count == 0 and record_count > 0:
    raise ValueError(
        f"COPY reported success but {TARGET_TABLE} is empty. "
        "Check STL_LOAD_ERRORS in Redshift for rejected rows."
    )

# ── Step 8: Analyse New Table ─────────────────────────────────────────────────
# ANALYZE updates query planner statistics for accurate join and filter estimates.

execute_sql(f"ANALYZE {TARGET_TABLE};")

# ── Step 9: Log COPY Errors (if any partial failures) ────────────────────────

copy_errors_sql = f"""
SELECT COUNT(*) AS error_count
FROM stl_load_errors
WHERE filename LIKE '%{SOURCE_TABLE}%'
  AND starttime > DATEADD(hour, -1, CURRENT_TIMESTAMP);
"""

err_stmt = execute_sql(copy_errors_sql, wait=True)
err_result = rdclient.get_statement_result(Id=err_stmt)
error_count = int(err_result["Records"][0][0]["longValue"])

if error_count > 0:
    log.warning(
        "%d COPY errors detected. Query STL_LOAD_ERRORS for details: "
        "SELECT * FROM stl_load_errors WHERE starttime > DATEADD(hour,-1,CURRENT_TIMESTAMP);",
        error_count,
    )

# ── Step 10: Emit CloudWatch Metrics ─────────────────────────────────────────

cw = boto3.client("cloudwatch")
cw.put_metric_data(
    Namespace="DataLake/ETL",
    MetricData=[
        {
            "MetricName": "RedshiftCopyRows",
            "Dimensions": [
                {"Name": "JobName",    "Value": JOB_NAME},
                {"Name": "SourceTable","Value": SOURCE_TABLE},
            ],
            "Value": float(loaded_count),
            "Unit": "Count",
        },
        {
            "MetricName": "RedshiftCopyDuration",
            "Dimensions": [
                {"Name": "JobName",    "Value": JOB_NAME},
                {"Name": "SourceTable","Value": SOURCE_TABLE},
            ],
            "Value": float(copy_duration),
            "Unit": "Seconds",
        },
        {
            "MetricName": "RedshiftCopyErrors",
            "Dimensions": [
                {"Name": "JobName",    "Value": JOB_NAME},
                {"Name": "SourceTable","Value": SOURCE_TABLE},
            ],
            "Value": float(error_count),
            "Unit": "Count",
        },
    ],
)

log.info(
    "COPY job complete. Table: %s | Loaded: %d rows | Duration: %ds | COPY errors: %d",
    TARGET_TABLE, loaded_count, copy_duration, error_count,
)

job.commit()
