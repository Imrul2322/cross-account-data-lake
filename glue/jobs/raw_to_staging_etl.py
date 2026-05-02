"""
AWS Glue PySpark ETL — Raw → Staging transformation job.

Worker Type Selection Rationale:
  G.2X  — 2 DPU per worker, 16 vCPU, 32 GB memory.
           Used for large stateful joins, window functions, and complex
           aggregations where shuffle spills to disk are the primary cost.
  G.1X  — 1 DPU per worker, 4 vCPU, 16 GB memory.
           Used for compute-bound, embarrassingly parallel transformations
           (column casting, regex cleaning, row filtering).
  G.025X — 0.25 DPU per worker; the streaming micro-batch worker type.
           Only valid when job_type=streaming. Drastic cost reduction for
           24/7 low-volume CDC streams vs. a full G.1X cluster.

Job arguments consumed from --job-args:
  --SOURCE_BUCKET       : Central Account A raw S3 bucket name
  --TARGET_BUCKET       : Central Account A staging S3 bucket name
  --CROSS_ACCOUNT_ROLE  : ARN of CrossAccountGlueRole-AccountA to assume
  --EXTERNAL_ID         : sts:ExternalId for the cross-account assume
  --SOURCE_DATABASE     : Glue catalog source database (datalake_raw)
  --TARGET_DATABASE     : Glue catalog target database (datalake_staging)
  --SOURCE_TABLE        : Glue catalog source table name
  --PARTITION_DATE      : ISO date string for the partition to process (YYYY-MM-DD)
  --ENABLE_BOOKMARKS    : "true"|"false" — enable Glue Job Bookmarks for incremental loads
"""

import sys
import boto3
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import ApplyMapping, Filter, SelectFields
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, DoubleType, TimestampType, BooleanType, DateType
)
from pyspark.sql.window import Window

# ── Job Argument Parsing ──────────────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "SOURCE_BUCKET",
    "TARGET_BUCKET",
    "CROSS_ACCOUNT_ROLE",
    "EXTERNAL_ID",
    "SOURCE_DATABASE",
    "TARGET_DATABASE",
    "SOURCE_TABLE",
    "PARTITION_DATE",
    "ENABLE_BOOKMARKS",
])

JOB_NAME        = args["JOB_NAME"]
SOURCE_BUCKET   = args["SOURCE_BUCKET"]
TARGET_BUCKET   = args["TARGET_BUCKET"]
CROSS_ACCOUNT_ROLE = args["CROSS_ACCOUNT_ROLE"]
EXTERNAL_ID     = args["EXTERNAL_ID"]
SOURCE_DATABASE = args["SOURCE_DATABASE"]
TARGET_DATABASE = args["TARGET_DATABASE"]
SOURCE_TABLE    = args["SOURCE_TABLE"]
PARTITION_DATE  = args["PARTITION_DATE"]
ENABLE_BOOKMARKS = args.get("ENABLE_BOOKMARKS", "true").lower() == "true"

partition_dt = datetime.strptime(PARTITION_DATE, "%Y-%m-%d")
YEAR, MONTH, DAY = (
    partition_dt.strftime("%Y"),
    partition_dt.strftime("%m"),
    partition_dt.strftime("%d"),
)

# ── Spark / Glue Context Initialization ──────────────────────────────────────

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(JOB_NAME, args)

# Broadcast timezone to all executors for consistent timestamp handling
spark.conf.set("spark.sql.session.timeZone", "UTC")
# Enable adaptive query execution — reduces shuffle partitions automatically
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
# Predicate pushdown on Parquet column statistics
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
spark.conf.set("spark.sql.parquet.mergeSchema", "false")

# ── Cross-Account STS Credential Vending ─────────────────────────────────────

def assume_cross_account_role(role_arn: str, external_id: str, session_name: str) -> dict:
    """Assume an Account A IAM role and return short-lived credentials."""
    sts = boto3.client("sts")
    response = sts.assume_role(
        RoleArn=role_arn,
        RoleSessionName=session_name,
        ExternalId=external_id,
        DurationSeconds=3600,
    )
    return response["Credentials"]

credentials = assume_cross_account_role(
    role_arn=CROSS_ACCOUNT_ROLE,
    external_id=EXTERNAL_ID,
    session_name=f"glue-etl-{SOURCE_TABLE}-{PARTITION_DATE}",
)

# Inject temporary credentials into Spark Hadoop config so S3A filesystem uses them
hadoop_conf = sc._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.access.key",        credentials["AccessKeyId"])
hadoop_conf.set("fs.s3a.secret.key",        credentials["SecretAccessKey"])
hadoop_conf.set("fs.s3a.session.token",     credentials["SessionToken"])
hadoop_conf.set("fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
# Use path-style addressing to avoid DNS resolution issues with cross-account buckets
hadoop_conf.set("fs.s3a.path.style.access", "true")

# ── Source Path (Hive-style partitioned) ─────────────────────────────────────

source_s3_path = (
    f"s3a://{SOURCE_BUCKET}/raw/{SOURCE_TABLE}/"
    f"year={YEAR}/month={MONTH}/day={DAY}/"
)
target_s3_path = (
    f"s3a://{TARGET_BUCKET}/staging/{SOURCE_TABLE}/"
    f"year={YEAR}/month={MONTH}/day={DAY}/"
)

print(f"[ETL] Source path : {source_s3_path}")
print(f"[ETL] Target path : {target_s3_path}")

# ── Read Raw Data via Glue Data Catalog ──────────────────────────────────────
# Using catalog read honors Lake Formation TBAC column-level grants automatically.

raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE,
    push_down_predicate=f"year='{YEAR}' AND month='{MONTH}' AND day='{DAY}'",
    additional_options={
        "jobBookmarkKeys": ["record_id"],
        "jobBookmarkKeysSortOrder": "asc",
    } if ENABLE_BOOKMARKS else {},
    transformation_ctx="raw_dyf",
)

print(f"[ETL] Raw record count: {raw_dyf.count()}")

# ── Schema Enforcement ────────────────────────────────────────────────────────
# Explicit ApplyMapping prevents schema drift from upstream producers from
# silently corrupting downstream Redshift COPY operations.

CANONICAL_SCHEMA = [
    # (source_column, source_type, target_column, target_type)
    ("record_id",        "string",    "record_id",        "string"),
    ("event_timestamp",  "string",    "event_timestamp",  "timestamp"),
    ("user_id",          "long",      "user_id",          "long"),
    ("session_id",       "string",    "session_id",       "string"),
    ("event_type",       "string",    "event_type",       "string"),
    ("product_id",       "string",    "product_id",       "string"),
    ("quantity",         "long",      "quantity",         "long"),
    ("unit_price",       "double",    "unit_price",       "double"),
    ("discount_pct",     "double",    "discount_pct",     "double"),
    ("currency_code",    "string",    "currency_code",    "string"),
    ("country_code",     "string",    "country_code",     "string"),
    ("channel",          "string",    "channel",          "string"),
    ("is_fraud_flag",    "boolean",   "is_fraud_flag",    "boolean"),
    ("department_tag",   "string",    "department_tag",   "string"),
    ("year",             "string",    "year",             "string"),
    ("month",            "string",    "month",            "string"),
    ("day",              "string",    "day",              "string"),
]

mapped_dyf = ApplyMapping.apply(
    frame=raw_dyf,
    mappings=CANONICAL_SCHEMA,
    transformation_ctx="mapped_dyf",
)

# Convert to DataFrame for richer transformations
df = mapped_dyf.toDF()

# ── Data Quality Validation ────────────────────────────────────────────────────

def validate_and_partition(df):
    """
    Split the DataFrame into valid and quarantined records.
    Quarantined records are written to a separate error prefix for
    downstream triage without halting the pipeline.
    """
    df = df.withColumn(
        "_dq_null_key",
        F.col("record_id").isNull() | F.col("event_timestamp").isNull() | F.col("user_id").isNull()
    ).withColumn(
        "_dq_negative_price",
        F.col("unit_price") < 0
    ).withColumn(
        "_dq_invalid_quantity",
        F.col("quantity") < 0
    ).withColumn(
        "_dq_failed",
        F.col("_dq_null_key") | F.col("_dq_negative_price") | F.col("_dq_invalid_quantity")
    )

    valid_df = df.filter(~F.col("_dq_failed")).drop(
        "_dq_null_key", "_dq_negative_price", "_dq_invalid_quantity", "_dq_failed"
    )
    quarantine_df = df.filter(F.col("_dq_failed"))

    return valid_df, quarantine_df

valid_df, quarantine_df = validate_and_partition(df)

quarantine_count = quarantine_df.count()
valid_count = valid_df.count()
print(f"[ETL] Valid records    : {valid_count}")
print(f"[ETL] Quarantine count : {quarantine_count}")

if quarantine_count > 0:
    quarantine_path = (
        f"s3a://{TARGET_BUCKET}/quarantine/{SOURCE_TABLE}/"
        f"year={YEAR}/month={MONTH}/day={DAY}/"
    )
    (quarantine_df
        .drop("_dq_null_key", "_dq_negative_price", "_dq_invalid_quantity")
        .write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .parquet(quarantine_path))
    print(f"[ETL] Quarantine records written to: {quarantine_path}")

# ── Business Transformations ──────────────────────────────────────────────────

def apply_business_transformations(df):
    # Normalize currency to uppercase (source producers may send mixed case)
    df = df.withColumn("currency_code", F.upper(F.trim(F.col("currency_code"))))
    df = df.withColumn("country_code",  F.upper(F.trim(F.col("country_code"))))
    df = df.withColumn("channel",       F.lower(F.trim(F.col("channel"))))

    # Compute gross revenue pre-discount
    df = df.withColumn(
        "gross_revenue",
        F.round(F.col("quantity") * F.col("unit_price"), 4)
    )

    # Compute net revenue after discount
    df = df.withColumn(
        "net_revenue",
        F.round(
            F.col("gross_revenue") * (1.0 - F.coalesce(F.col("discount_pct"), F.lit(0.0))),
            4
        )
    )

    # Deduplicate — keep the latest record per (record_id) within this partition.
    # This handles upstream at-least-once delivery guarantees.
    window_spec = Window.partitionBy("record_id").orderBy(F.col("event_timestamp").desc())
    df = (df
          .withColumn("_row_num", F.row_number().over(window_spec))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num"))

    # Add ETL metadata columns
    df = df.withColumn("etl_job_name",      F.lit(JOB_NAME))
    df = df.withColumn("etl_processed_at",  F.lit(datetime.now(timezone.utc).isoformat()))
    df = df.withColumn("etl_source_table",  F.lit(SOURCE_TABLE))

    return df

transformed_df = apply_business_transformations(valid_df)

# ── G.2X Worker Type — Large Stateful Join ────────────────────────────────────
# Product dimension enrichment requires a broadcast join if the dim table is
# small enough, otherwise a sort-merge join on G.2X workers.
# Spark AQE will convert to broadcast automatically if under autoBroadcastJoinThreshold.

product_dim_path = f"s3a://{TARGET_BUCKET}/dimensions/product_dim/latest/"

try:
    product_dim_df = spark.read.parquet(product_dim_path)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))  # 50 MB

    transformed_df = transformed_df.join(
        F.broadcast(product_dim_df.select("product_id", "product_name", "product_category")),
        on="product_id",
        how="left"
    )
    print("[ETL] Product dimension join completed")
except Exception as e:
    # Dimension table may not exist on first run — degrade gracefully
    print(f"[ETL] WARN: Product dim join skipped — {e}")
    transformed_df = transformed_df.withColumn("product_name",     F.lit(None).cast(StringType()))
    transformed_df = transformed_df.withColumn("product_category", F.lit(None).cast(StringType()))

# ── Write Staging Output ──────────────────────────────────────────────────────
# Coalesce to avoid producing thousands of small part files for narrow partitions.
# Target ~128 MB per output file for optimal Redshift COPY and Athena scan performance.

record_count_for_coalesce = transformed_df.count()
target_file_size_mb = 128
estimated_row_size_bytes = 512
target_partitions = max(1, (record_count_for_coalesce * estimated_row_size_bytes) // (target_file_size_mb * 1024 * 1024))

print(f"[ETL] Writing {record_count_for_coalesce} records to staging ({target_partitions} partitions)")

staging_dyf = DynamicFrame.fromDF(
    transformed_df.coalesce(int(target_partitions)),
    glueContext,
    "staging_dyf"
)

glueContext.write_dynamic_frame.from_options(
    frame=staging_dyf,
    connection_type="s3",
    connection_options={
        "path": target_s3_path,
        "partitionKeys": ["year", "month", "day"],
    },
    format="glueparquet",
    format_options={
        "compression": "snappy",
        "useGlueParquetWriter": True,
    },
    transformation_ctx="staging_output",
)

# ── Glue Catalog Update ───────────────────────────────────────────────────────
# Register the new partition in the Glue Data Catalog so downstream crawlers
# and Athena queries discover it without a full re-crawl.

glue_client = boto3.client("glue")

try:
    glue_client.batch_create_partition(
        DatabaseName=TARGET_DATABASE,
        TableName=SOURCE_TABLE,
        PartitionInputList=[{
            "Values": [YEAR, MONTH, DAY],
            "StorageDescriptor": {
                "Location": target_s3_path,
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                },
            },
        }]
    )
    print(f"[ETL] Partition registered in Glue Catalog: year={YEAR}/month={MONTH}/day={DAY}")
except glue_client.exceptions.AlreadyExistsException:
    glue_client.update_partition(
        DatabaseName=TARGET_DATABASE,
        TableName=SOURCE_TABLE,
        PartitionValueList=[YEAR, MONTH, DAY],
        PartitionInput={
            "Values": [YEAR, MONTH, DAY],
            "StorageDescriptor": {"Location": target_s3_path},
        }
    )
    print(f"[ETL] Existing partition updated in Glue Catalog")

# ── Emit Custom CloudWatch Metric ─────────────────────────────────────────────

cw_client = boto3.client("cloudwatch")
cw_client.put_metric_data(
    Namespace="DataLake/ETL",
    MetricData=[
        {
            "MetricName": "RecordsProcessed",
            "Dimensions": [
                {"Name": "JobName",    "Value": JOB_NAME},
                {"Name": "SourceTable","Value": SOURCE_TABLE},
            ],
            "Value": float(record_count_for_coalesce),
            "Unit": "Count",
        },
        {
            "MetricName": "QuarantinedRecords",
            "Dimensions": [
                {"Name": "JobName",    "Value": JOB_NAME},
                {"Name": "SourceTable","Value": SOURCE_TABLE},
            ],
            "Value": float(quarantine_count),
            "Unit": "Count",
        },
    ]
)

print(f"[ETL] Job completed successfully. Processed: {record_count_for_coalesce}, Quarantined: {quarantine_count}")

job.commit()
