# ETL Pipeline

## 1. Overview

The ETL (Extract, Transform, Load) layer is implemented as an AWS Glue PySpark job (`raw_to_staging_etl.py`). It runs on a fully managed, serverless Apache Spark cluster and is responsible for transforming raw, untrusted data into clean, validated, enriched Parquet files in the staging zone.

**File:** `glue/jobs/raw_to_staging_etl.py`

---

## 2. Job Arguments

The job is parameterised entirely through Glue job arguments. No values are hard-coded.

| Argument | Required | Description |
|---|---|---|
| `--SOURCE_BUCKET` | Yes | Account A raw S3 bucket name |
| `--TARGET_BUCKET` | Yes | Account A staging S3 bucket name |
| `--CROSS_ACCOUNT_ROLE` | Yes | ARN of `CrossAccountGlueRole-AccountA` to assume |
| `--EXTERNAL_ID` | Yes | STS ExternalId for cross-account role assumption |
| `--SOURCE_DATABASE` | Yes | Glue Catalog source database (`datalake_raw`) |
| `--TARGET_DATABASE` | Yes | Glue Catalog target database (`datalake_staging`) |
| `--SOURCE_TABLE` | Yes | Glue Catalog table name (e.g. `events`) |
| `--PARTITION_DATE` | Yes | ISO date string `YYYY-MM-DD` for the partition to process |
| `--ENABLE_BOOKMARKS` | No | `"true"` or `"false"`. Default: `"true"` |

---

## 3. Worker Type Selection

Choosing the wrong Glue worker type is the **primary source of over-spending** in Glue ETL. The project codifies the decision criteria:

### G.2X — Memory-Optimised

**DPU:** 2 per worker
**vCPU:** 16
**Memory:** 32 GB
**Disk:** 128 GB NVMe SSD

**Use when:**
- Large shuffle operations (joins between tables with millions of rows)
- Window functions with large partition keys (unbounded window frames)
- Complex multi-level aggregations that spill to disk
- Reading wide Parquet files (many columns, large row groups)

**Example workloads:** Joining `fact_events` (100M rows) against `product_dim` (5M rows) without broadcasting, computing 90-day rolling averages partitioned by user and product.

### G.1X — Compute-Optimised (Default)

**DPU:** 1 per worker
**vCPU:** 4
**Memory:** 16 GB
**Disk:** 64 GB NVMe SSD

**Use when:**
- Column casting and type coercion
- Row-level filtering and deduplication
- String normalisation and regex matching
- Small-to-medium joins with broadcast-eligible dimensions

**This project's default worker type.** The daily events partition is typically 200–500 MB uncompressed Parquet — well within G.1X capacity at 10 workers.

### G.025X — Micro-Batch Streaming

**DPU:** 0.25 per worker
**vCPU:** 1
**Memory:** 4 GB

**Use when:**
- `job_type=streaming` (Glue Structured Streaming)
- Continuous CDC stream processing (low-volume, 24/7)
- Micro-batch ingestion from Kinesis or Kafka

**Cost impact:** A 24/7 G.1X cluster at 10 workers costs ~$17/day. The same workload on G.025X at 10 workers costs ~$4.25/day — **75% savings** for streaming pipelines.

### Decision Matrix

```
Is the job streaming (continuous)?
  └─► YES → G.025X

Is the job batch?
  ├─► Are joins between large tables (both > 10M rows)?       → G.2X
  ├─► Are window functions unbounded or spanning many days?    → G.2X
  ├─► Is data volume per partition > 50 GB uncompressed?       → G.2X
  └─► Otherwise (column transforms, filters, small joins)      → G.1X
```

---

## 4. Execution Steps

### Step 1 — Argument Resolution

```python
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_BUCKET", ...])
```

Glue's `getResolvedOptions` safely reads job parameters, preventing injection attacks through argument string manipulation.

### Step 2 — Spark Configuration

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.parquet.filterPushdown", "true")
spark.conf.set("spark.sql.session.timeZone", "UTC")
```

- **Adaptive Query Execution (AQE):** Automatically adjusts the number of shuffle partitions based on actual data statistics. Prevents the common problem of 200 shuffle partitions for a 50 MB dataset.
- **Parquet filter pushdown:** Column statistics in Parquet row groups are used to skip reading entire row groups that don't match the filter predicate — dramatically reduces I/O for time-range queries.
- **UTC timezone:** Prevents timestamp arithmetic bugs when source systems produce timestamps in mixed timezones.

### Step 3 — Cross-Account STS Credential Vending

```python
credentials = sts.assume_role(
    RoleArn=CROSS_ACCOUNT_ROLE,
    RoleSessionName=f"glue-etl-{SOURCE_TABLE}-{PARTITION_DATE}",
    ExternalId=EXTERNAL_ID,
    DurationSeconds=3600,
)

hadoop_conf.set("fs.s3a.access.key",    credentials["AccessKeyId"])
hadoop_conf.set("fs.s3a.secret.key",    credentials["SecretAccessKey"])
hadoop_conf.set("fs.s3a.session.token", credentials["SessionToken"])
hadoop_conf.set("fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
```

The temporary STS credentials (valid for 1 hour) are injected directly into Spark's Hadoop configuration so the S3A filesystem driver in every Spark executor uses them. The job session name includes the table and date for audit traceability in CloudTrail.

### Step 4 — Catalog-Based Read

```python
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE,
    push_down_predicate=f"year='{YEAR}' AND month='{MONTH}' AND day='{DAY}'",
)
```

Reading via the Glue Data Catalog (rather than direct S3 path) has two benefits:

1. **Lake Formation enforcement:** The catalog read triggers LF credential vending, ensuring LF-Tag column grants are applied. Columns the Glue role is not granted will be absent from the returned DynamicFrame.
2. **Partition pruning:** The `push_down_predicate` tells Glue to only load the specific day's partition instead of scanning the entire table — critical for performance as the table grows to years of data.

### Step 5 — Schema Enforcement (`ApplyMapping`)

```python
CANONICAL_SCHEMA = [
    ("record_id",       "string",  "record_id",       "string"),
    ("event_timestamp", "string",  "event_timestamp",  "timestamp"),
    ("unit_price",      "double",  "unit_price",       "double"),
    ...
]

mapped_dyf = ApplyMapping.apply(frame=raw_dyf, mappings=CANONICAL_SCHEMA)
```

`ApplyMapping` performs two operations simultaneously:
- **Rename:** Maps source column name to target column name (handles upstream naming inconsistencies)
- **Cast:** Converts source data type to target type (e.g. string timestamps → proper `timestamp` type)

Any column not in the mapping is dropped. Any column listed in the mapping but absent in the source becomes `null`. This prevents schema drift from upstream producers from silently corrupting downstream Redshift COPY operations.

### Step 6 — Data Quality Validation

The DQ check creates boolean flag columns for each rule violation, then splits the DataFrame:

```
Input DataFrame
       │
       ▼
Apply DQ Rules:
  _dq_null_key:        record_id IS NULL OR event_timestamp IS NULL
  _dq_negative_price:  unit_price < 0
  _dq_invalid_quantity: quantity < 0
  _dq_failed:          OR of all rules
       │
       ├─► valid_df (filter WHERE NOT _dq_failed)   → continues pipeline
       └─► quarantine_df (filter WHERE _dq_failed)  → written to quarantine prefix
```

**Quarantine prefix pattern:**
```
s3://staging-bucket/quarantine/events/year=2026/month=05/day=01/
```

The quarantine data is preserved for analysis and reprocessing. The pipeline **does not fail** when quarantine records exist — it emits a CloudWatch metric (`QuarantinedRecords`) that triggers an alarm when the count exceeds a threshold.

### Step 7 — Business Transformations

| Transformation | Implementation | Reason |
|---|---|---|
| Currency normalisation | `F.upper(F.trim(col("currency_code")))` | Source systems emit `USD`, `usd`, `Usd` inconsistently |
| Country normalisation | `F.upper(F.trim(col("country_code")))` | Same inconsistency |
| Channel normalisation | `F.lower(F.trim(col("channel")))` | Standardise to lowercase for downstream grouping |
| Gross revenue | `quantity × unit_price` | Computed field, not trusted from source |
| Net revenue | `gross_revenue × (1 - discount_pct)` | Applied after source discount validation |
| Deduplication | `ROW_NUMBER() OVER(PARTITION BY record_id ORDER BY event_timestamp DESC)` | Keep latest version of a record if re-sent by source |

The deduplication step uses a Spark Window function to assign a row number within each `record_id` partition, ordered by timestamp descending. Only rows with `_row_num == 1` (the latest version) are kept.

### Step 8 — Product Dimension Join

```python
product_dim_df = spark.read.parquet(product_dim_path)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))

transformed_df = transformed_df.join(
    F.broadcast(product_dim_df.select("product_id", "product_name", "product_category")),
    on="product_id",
    how="left"
)
```

If the product dimension table is under 50 MB, Spark automatically uses a **broadcast join** — shipping the small table to every executor's memory and avoiding a costly shuffle. The `try/except` block gracefully handles the case where the dimension table doesn't exist yet (first pipeline run).

### Step 9 — Output File Sizing

```python
target_partitions = max(1, (record_count * estimated_row_size_bytes) // (128 * 1024 * 1024))
transformed_df.coalesce(int(target_partitions)).write.parquet(...)
```

The coalesce calculation targets **128 MB per output file**. This is the optimal size for:
- **Redshift COPY:** Parallel file loading works best with files between 100–250 MB
- **Athena:** Parquet row group scans are most efficient at 128 MB
- **S3 GET requests:** Avoids the problem of thousands of tiny files (S3 request overhead)

### Step 10 — Glue Catalog Partition Registration

After writing the output, the job registers the new partition directly via the Glue API using `batch_create_partition`. This is more efficient than waiting for a Glue Crawler to discover it and avoids the 10–30 minute crawler run time for partition-only changes.

### Step 11 — CloudWatch Custom Metrics

```python
cw.put_metric_data(Namespace="DataLake/ETL", MetricData=[
    {"MetricName": "RecordsProcessed", "Value": float(record_count)},
    {"MetricName": "QuarantinedRecords", "Value": float(quarantine_count)},
])
```

These metrics drive the CloudWatch alarms defined in the Operations documentation.

---

## 5. Glue Job Bookmarks

When `ENABLE_BOOKMARKS=true`, Glue Job Bookmarks track which data has already been processed. On re-runs of a failed job, Glue automatically skips records that were successfully processed in a previous run.

```
Run 1: Process records 1–10,000    → Bookmark stores last processed offset
Run 1: FAILED at record 8,000
Re-run: Continues from record 8,001 → Avoids reprocessing and duplicate output
```

**Bookmark key:** `record_id` with ascending sort order. This ensures bookmark state is deterministic regardless of partition ordering on S3.

---

## 6. Error Handling

| Error Condition | Behaviour |
|---|---|
| STS AssumeRole fails (wrong ExternalId, role deleted) | Job fails immediately with `ClientError` — DAG retry logic handles |
| Source partition empty | `raw_dyf.count() == 0` → Glue writes zero-row Parquet file; no error |
| All records fail DQ | `valid_count == 0` → Writes zero-row staging file; quarantine receives all records |
| Product dimension join fails (dim not found) | Graceful degradation — `product_name` and `product_category` set to `null` |
| KMS decrypt fails (key policy changed) | Job fails with `KMSDisabledException` — escalate to infra team |
| Catalog partition already exists | `AlreadyExistsException` caught → partition updated instead |

---

## 7. Performance Tuning Guide

### For Small Daily Partitions (< 1 GB)

```
Worker Type: G.1X
Num Workers: 5
Shuffle partitions: auto (AQE)
```

### For Large Daily Partitions (1–50 GB)

```
Worker Type: G.1X
Num Workers: 20
spark.sql.adaptive.advisoryPartitionSizeInBytes: 134217728 (128 MB)
```

### For Very Large Partitions with Complex Joins (> 50 GB)

```
Worker Type: G.2X
Num Workers: 20
spark.sql.autoBroadcastJoinThreshold: -1 (disable broadcast, use sort-merge)
spark.sql.shuffle.partitions: 800
```

### For Streaming / Continuous Ingestion

```
Worker Type: G.025X
Num Workers: 10
job_type: streaming
trigger_interval: 60 seconds
```
