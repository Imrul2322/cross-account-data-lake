"""
AWS Glue Structured Streaming ETL — Continuous CDC Ingestion (G.025X)

This job consumes Change Data Capture (CDC) events from an Amazon Kinesis
Data Stream in real time, applies lightweight transformations, and writes
micro-batches to the Account A raw S3 bucket in Hive-partitioned Parquet
format — creating the Bronze layer entries that the nightly batch DAG then
promotes to Silver and Gold.

Worker Type: G.025X  (0.25 DPU = 1 vCPU, 4 GB RAM)
─────────────────────────────────────────────────────
G.025X is the ONLY supported worker type for Glue Streaming jobs. It is
optimised for low-latency, low-volume micro-batch processing where data
arrives continuously but each batch is small (< 100 MB). Running a full
G.1X cluster (even 2 workers) for 24/7 streaming would cost ~3.5× more
for the same throughput on typical CDC volumes.

Cost comparison (10 workers, 24/7):
  G.1X   × 10  =  10 DPU × $0.44/hr × 24hr × 30d  =  $3,168/month
  G.025X × 10  =  2.5 DPU × $0.44/hr × 24hr × 30d  =  $792/month   (-75%)

Job arguments:
  --KINESIS_STREAM_ARN      : ARN of the source Kinesis Data Stream
  --TARGET_BUCKET           : Account A raw S3 bucket (cross-account write)
  --CROSS_ACCOUNT_ROLE      : ARN of CrossAccountGlueRole-AccountA
  --EXTERNAL_ID             : STS ExternalId
  --TARGET_TABLE            : Logical table name (used for S3 prefix + catalog)
  --TARGET_DATABASE         : Glue Catalog database (datalake_raw)
  --CHECKPOINT_LOCATION     : S3 path for Spark Structured Streaming checkpoint
  --MICRO_BATCH_WINDOW_SECS : Trigger interval in seconds (default: 60)
  --STARTING_POSITION       : LATEST | TRIM_HORIZON | AT_TIMESTAMP
"""

import sys
import json
import logging
from datetime import datetime, timezone

import boto3

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, DoubleType, TimestampType, BooleanType
)

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

# ── Argument Parsing ──────────────────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "KINESIS_STREAM_ARN",
    "TARGET_BUCKET",
    "CROSS_ACCOUNT_ROLE",
    "EXTERNAL_ID",
    "TARGET_TABLE",
    "TARGET_DATABASE",
    "CHECKPOINT_LOCATION",
])

JOB_NAME             = args["JOB_NAME"]
KINESIS_STREAM_ARN   = args["KINESIS_STREAM_ARN"]
TARGET_BUCKET        = args["TARGET_BUCKET"]
CROSS_ACCOUNT_ROLE   = args["CROSS_ACCOUNT_ROLE"]
EXTERNAL_ID          = args["EXTERNAL_ID"]
TARGET_TABLE         = args["TARGET_TABLE"]
TARGET_DATABASE      = args["TARGET_DATABASE"]
CHECKPOINT_LOCATION  = args["CHECKPOINT_LOCATION"]
MICRO_BATCH_WINDOW   = int(args.get("MICRO_BATCH_WINDOW_SECS", "60"))
STARTING_POSITION    = args.get("STARTING_POSITION", "LATEST")

# ── Spark / Glue Initialisation ───────────────────────────────────────────────

sc          = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(JOB_NAME, args)

spark.conf.set("spark.sql.session.timeZone",                    "UTC")
spark.conf.set("spark.sql.adaptive.enabled",                    "true")
spark.conf.set("spark.sql.streaming.stateStore.providerClass",
               "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")

# ── Cross-Account STS Credential Setup ───────────────────────────────────────

def refresh_cross_account_credentials() -> dict:
    """Obtain fresh STS credentials for Account A S3 writes.
    Called once at start and re-called inside the micro-batch function
    if credentials are nearing expiry (token TTL = 3600s).
    """
    sts = boto3.client("sts")
    resp = sts.assume_role(
        RoleArn=CROSS_ACCOUNT_ROLE,
        RoleSessionName=f"glue-streaming-{TARGET_TABLE}",
        ExternalId=EXTERNAL_ID,
        DurationSeconds=3600,
    )
    return resp["Credentials"]


creds = refresh_cross_account_credentials()

hadoop_conf = sc._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.access.key",        creds["AccessKeyId"])
hadoop_conf.set("fs.s3a.secret.key",        creds["SecretAccessKey"])
hadoop_conf.set("fs.s3a.session.token",     creds["SessionToken"])
hadoop_conf.set("fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
hadoop_conf.set("fs.s3a.path.style.access", "true")

# ── CDC Event Schema ──────────────────────────────────────────────────────────
# CDC events arriving from the Kinesis stream are JSON-encoded. The outer
# schema is the Kinesis record envelope; the inner payload is the CDC event.

KINESIS_SCHEMA = StructType([
    StructField("approximateArrivalTimestamp", TimestampType(), True),
    StructField("partitionKey",                StringType(),    True),
    StructField("sequenceNumber",              StringType(),    True),
    StructField("data",                        StringType(),    True),  # base64-decoded JSON
])

CDC_EVENT_SCHEMA = StructType([
    StructField("record_id",        StringType(),    False),
    StructField("event_timestamp",  StringType(),    True),
    StructField("user_id",          LongType(),      True),
    StructField("session_id",       StringType(),    True),
    StructField("event_type",       StringType(),    True),
    StructField("product_id",       StringType(),    True),
    StructField("quantity",         LongType(),      True),
    StructField("unit_price",       DoubleType(),    True),
    StructField("discount_pct",     DoubleType(),    True),
    StructField("currency_code",    StringType(),    True),
    StructField("country_code",     StringType(),    True),
    StructField("channel",          StringType(),    True),
    StructField("is_fraud_flag",    BooleanType(),   True),
    StructField("department_tag",   StringType(),    True),
    StructField("operation",        StringType(),    True),   # INSERT / UPDATE / DELETE
])

# ── Source: Kinesis Data Stream ───────────────────────────────────────────────
# Glue's native Kinesis source handles shard discovery, offset management,
# and EFO (Enhanced Fan-Out) automatically.

kinesis_df = glueContext.create_data_frame.from_options(
    connection_type="kinesis",
    connection_options={
        "typeOfData":       "kinesis",
        "streamARN":        KINESIS_STREAM_ARN,
        "classification":   "json",
        "startingPosition": STARTING_POSITION,
        "inferSchema":      "true",
    },
    transformation_ctx="kinesis_source",
)

# ── Micro-Batch Processing Function ──────────────────────────────────────────

_batch_counter = {"count": 0}
_cred_refresh_at = {"time": datetime.now(timezone.utc).timestamp()}


def process_micro_batch(batch_df, batch_id: int) -> None:
    """
    Called by Spark Structured Streaming for every micro-batch.
    Runs once per MICRO_BATCH_WINDOW_SECS with whatever records arrived.
    Empty batches still invoke this function — guard with count check.
    """
    if batch_df.rdd.isEmpty():
        log.info("Batch %d: empty — skipping", batch_id)
        return

    now = datetime.now(timezone.utc)
    record_count = batch_df.count()
    log.info("Batch %d: processing %d records", batch_id, record_count)

    # ── Refresh STS credentials every 45 minutes ─────────────────────────
    # Token TTL is 3600s; refresh at 45-minute intervals to avoid expiry
    # mid-batch on long-running Spark operations.
    elapsed = now.timestamp() - _cred_refresh_at["time"]
    if elapsed > 2700:  # 45 minutes
        log.info("Refreshing cross-account STS credentials")
        new_creds = refresh_cross_account_credentials()
        hadoop_conf.set("fs.s3a.access.key",    new_creds["AccessKeyId"])
        hadoop_conf.set("fs.s3a.secret.key",    new_creds["SecretAccessKey"])
        hadoop_conf.set("fs.s3a.session.token", new_creds["SessionToken"])
        _cred_refresh_at["time"] = now.timestamp()

    # ── Parse JSON payload from Kinesis record data field ─────────────────
    parsed_df = batch_df.withColumn(
        "payload", F.from_json(F.col("data"), CDC_EVENT_SCHEMA)
    ).select("payload.*", "approximateArrivalTimestamp")

    # ── Filter out DELETE operations (soft deletes handled in MERGE) ──────
    parsed_df = parsed_df.filter(
        F.col("operation").isin("INSERT", "UPDATE") | F.col("operation").isNull()
    )

    # ── Drop operation metadata column ────────────────────────────────────
    parsed_df = parsed_df.drop("operation")

    # ── Parse event_timestamp from string to proper timestamp ─────────────
    parsed_df = parsed_df.withColumn(
        "event_timestamp",
        F.to_timestamp(F.col("event_timestamp"))
    )

    # ── Add Hive partition columns ─────────────────────────────────────────
    parsed_df = (
        parsed_df
        .withColumn("year",  F.date_format(F.col("event_timestamp"), "yyyy"))
        .withColumn("month", F.date_format(F.col("event_timestamp"), "MM"))
        .withColumn("day",   F.date_format(F.col("event_timestamp"), "dd"))
        .drop("approximateArrivalTimestamp")
    )

    # ── Remove null record_id rows ─────────────────────────────────────────
    valid_df = parsed_df.filter(F.col("record_id").isNotNull())
    dropped = record_count - valid_df.count()
    if dropped > 0:
        log.warning("Batch %d: dropped %d records with null record_id", batch_id, dropped)

    # ── Write to Account A raw S3 (Hive-partitioned Parquet) ──────────────
    # append mode + Hive partitioning ensures concurrent micro-batches on
    # different dates/hours never overwrite each other.
    target_path = f"s3a://{TARGET_BUCKET}/raw/{TARGET_TABLE}/"

    (valid_df
        .write
        .mode("append")
        .partitionBy("year", "month", "day")
        .option("compression", "snappy")
        .parquet(target_path))

    # ── Emit CloudWatch Metrics ────────────────────────────────────────────
    cw = boto3.client("cloudwatch")
    cw.put_metric_data(
        Namespace="DataLake/Streaming",
        MetricData=[
            {
                "MetricName": "StreamingRecordsWritten",
                "Dimensions": [
                    {"Name": "JobName",    "Value": JOB_NAME},
                    {"Name": "SourceTable","Value": TARGET_TABLE},
                ],
                "Value": float(valid_df.count()),
                "Unit": "Count",
                "Timestamp": now,
            },
            {
                "MetricName": "StreamingDroppedRecords",
                "Dimensions": [
                    {"Name": "JobName",    "Value": JOB_NAME},
                    {"Name": "SourceTable","Value": TARGET_TABLE},
                ],
                "Value": float(dropped),
                "Unit": "Count",
                "Timestamp": now,
            },
        ],
    )

    _batch_counter["count"] += 1
    log.info(
        "Batch %d complete. Written: %d | Dropped: %d | Total batches: %d",
        batch_id, valid_df.count(), dropped, _batch_counter["count"],
    )


# ── Start Streaming Query ─────────────────────────────────────────────────────
# foreachBatch executes process_micro_batch for each trigger interval.
# checkpointLocation persists Spark's offset tracking — critical for
# exactly-once semantics after job restarts.

streaming_query = (
    kinesis_df.writeStream
    .foreachBatch(process_micro_batch)
    .option("checkpointLocation", CHECKPOINT_LOCATION)
    .trigger(processingTime=f"{MICRO_BATCH_WINDOW} seconds")
    .queryName(f"streaming_{TARGET_TABLE}")
    .start()
)

log.info(
    "Streaming query started. Table: %s | Trigger: %ss | Checkpoint: %s",
    TARGET_TABLE, MICRO_BATCH_WINDOW, CHECKPOINT_LOCATION,
)

# Block until the job is stopped externally (via Glue console or MWAA)
# or until a fatal error occurs. Glue manages the lifetime of this job.
streaming_query.awaitTermination()

job.commit()
