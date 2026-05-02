# Operations & Monitoring

## 1. CloudWatch Alarms Reference

All alarms are defined in the CloudFormation stacks. This table serves as the operational runbook index.

| Alarm Name | Namespace | Metric | Threshold | Runbook |
|---|---|---|---|---|
| `mwaa-failed-tasks-prod` | `AmazonMWAA` | `FailedTasks` | > 3 in 5 min | [§3.1](#31-mwaa-failed-tasks) |
| `mwaa-queued-tasks-high-prod` | `AmazonMWAA` | `QueuedTasks` | > 50 in 5 min | [§3.2](#32-mwaa-queued-tasks-high) |
| `redshift-serverless-rpu-usage-prod` | `AWS/Redshift-Serverless` | `ComputeSeconds` | > 720 in 15 min | [§3.3](#33-redshift-high-compute) |
| `datalake-etl-records-processed` | `DataLake/ETL` | `RecordsProcessed` | < 1 | [§3.4](#34-zero-records-processed) |
| `datalake-etl-quarantine-high` | `DataLake/ETL` | `QuarantinedRecords` | > 1000 | [§3.5](#35-high-quarantine-count) |
| `datalake-pipeline-no-success` | `DataLake/Pipeline` | `DAGRunSuccess` | 0 for 26 hours | [§3.6](#36-missed-daily-sla) |

---

## 2. CloudWatch Log Groups

| Component | Log Group | Retention |
|---|---|---|
| MWAA DAG processing | `airflow-{env}-DAGProcessing` | 30 days |
| MWAA Scheduler | `airflow-{env}-Scheduler` | 30 days |
| MWAA Worker tasks | `airflow-{env}-Task` | 90 days |
| MWAA Webserver | `airflow-{env}-WebServer` | 7 days |
| Glue ETL job (driver) | `/aws-glue/jobs/output` | 30 days |
| Glue ETL job (errors) | `/aws-glue/jobs/error` | 90 days |
| Redshift user activity | From namespace log export | 30 days |
| VPC Flow Logs | `/aws/vpc/flowlogs` | 30 days |

---

## 3. Runbooks

### 3.1 MWAA Failed Tasks

**Alarm:** `mwaa-failed-tasks-prod` fires when > 3 tasks fail within 5 minutes.

**Diagnostic steps:**

```bash
# 1. Find the failed DAG run and task in MWAA UI
#    Navigate to MWAA Webserver → DAGs → cross_account_serverless_etl → Graph View

# 2. View task logs for the failed task
aws logs filter-log-events \
  --log-group-name "airflow-datalake-orchestration-Task" \
  --filter-pattern "ERROR" \
  --start-time $(date -d "1 hour ago" +%s)000 \
  --query "events[*].message" \
  --output text

# 3. Check if it's a transient AWS API error (rate limiting, temporary outage)
aws logs filter-log-events \
  --log-group-name "airflow-datalake-orchestration-Task" \
  --filter-pattern "ThrottlingException OR ServiceUnavailable OR RequestTimeout"
```

**Common causes and resolutions:**

| Cause | Symptoms | Resolution |
|---|---|---|
| STS AssumeRole fails | `AccessDenied: sts:AssumeRole` | Verify `ExternalId` in Airflow Variables matches IAM role trust policy |
| Glue job timeout | Task marked FAILED after 4h | Increase `execution_timeout` or Glue job timeout; check for data skew |
| Redshift Data API timeout | `StatementFailed` in polling | Check `staging.etl_audit_log` for SQL error message; fix stored procedure |
| MWAA worker OOM | Worker process killed | Scale `MWAAEnvironmentClass` up; check for memory leak in custom operators |
| Cross-account S3 access denied | `403 Forbidden` on S3 read | Check bucket policy AllowList; ensure Account B role ARN is exact match |

---

### 3.2 MWAA Queued Tasks High

**Alarm:** `mwaa-queued-tasks-high-prod` fires when > 50 tasks are queued.

This indicates that the current MaxWorkers setting is insufficient for the current concurrency level.

**Immediate resolution:**
1. Navigate to MWAA console → Edit environment
2. Increase `MaxWorkers` from 10 to 20
3. The change takes effect within 5–10 minutes

**Permanent fix:** Update the MWAA CloudFormation stack with higher `MaxWorkers` parameter.

**Investigation:** If tasks queue even at low concurrency, check for stuck tasks holding worker slots in `poke` mode. Convert all sensors to `reschedule` mode (already done in this project).

---

### 3.3 Redshift High Compute

**Alarm:** `redshift-serverless-rpu-usage-prod` fires on sustained high compute usage.

**Diagnostic steps:**

```sql
-- Find currently running or recently completed expensive queries
SELECT query_id, query_text, elapsed_time/1000000 AS elapsed_seconds,
       rows_produced, result_cache_hit
FROM sys_query_history
WHERE status IN ('running', 'failed')
   OR (status = 'success' AND elapsed_time > 300000000)  -- > 5 min
ORDER BY elapsed_time DESC
LIMIT 20;

-- Check WLM queue depth
SELECT service_class, num_queued_queries, num_executing_queries,
       max_wlm_concurrency
FROM stv_wlm_service_class_state
ORDER BY service_class;

-- Find queries with most disk spillage (candidates for G.2X workers)
SELECT query, substring(querytxt, 1, 80) AS query_text,
       is_diskbased, rows, bytes
FROM svl_query_summary
WHERE is_diskbased = 't'
ORDER BY bytes DESC
LIMIT 10;
```

**Resolution:**
- If the runaway query is the stored procedure: investigate the MERGE plan with `EXPLAIN`
- If legitimate peak load: increase `BaseRPU` in CloudFormation (triggers workgroup update)
- If a user query from the analytics schema: consider WLM queue isolation

---

### 3.4 Zero Records Processed

**Alarm:** Fires when the Glue `RecordsProcessed` metric = 0.

**Causes:**
1. Upstream system produced an empty partition (valid — business will know)
2. Glue push_down_predicate returned no rows (partition date mismatch)
3. All records failed data quality checks (100% quarantine rate)

**Diagnostic steps:**

```bash
# Check quarantine count for the same run
aws cloudwatch get-metric-statistics \
  --namespace DataLake/ETL \
  --metric-name QuarantinedRecords \
  --dimensions Name=JobName,Value=raw-to-staging-etl \
  --start-time $(date -u -d "2 hours ago" +%Y-%m-%dT%H:%M:%SZ) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ) \
  --period 3600 --statistics Sum

# Check if quarantine prefix has files
aws s3 ls \
  --profile dataeng-admin \
  s3://enterprise-datalake-staging-<ACCT>-<REGION>/quarantine/events/ \
  --recursive --human-readable
```

---

### 3.5 High Quarantine Count

**Alarm:** Fires when > 1,000 records fail data quality checks in a single run.

**Diagnostic steps:**

```bash
# 1. Read quarantine files to identify failure patterns
aws s3 cp \
  s3://enterprise-datalake-staging-<ACCT>/quarantine/events/year=<Y>/month=<M>/day=<D>/ \
  /tmp/quarantine/ --recursive --profile dataeng-admin

# Use PyArrow or pandas to inspect
python3 -c "
import pandas as pd
import pyarrow.parquet as pq
df = pq.read_table('/tmp/quarantine/').to_pandas()
print(df[['_dq_null_key','_dq_negative_price','_dq_invalid_quantity']].sum())
print(df.head())
"
```

**Common failure patterns:**

| Failure Column | Cause | Upstream Fix |
|---|---|---|
| `_dq_null_key` | Source system emitting rows with null `record_id` | Check upstream event producer for ID generation bug |
| `_dq_negative_price` | Refunds coded as negative prices | Change upstream to use `event_type=refund` with positive price |
| `_dq_invalid_quantity` | Negative quantities for returns | Same — use positive quantity with refund event type |

---

### 3.6 Missed Daily SLA

**Alarm:** Fires when `DAGRunSuccess` count = 0 over a 26-hour window (allowing for up to 2 hours of late upstream data arrival).

**Escalation path:**
1. Check MWAA console for DAG run status
2. If DAG is stuck in sensor: upstream data has not arrived — escalate to upstream team
3. If DAG failed mid-pipeline: follow task-specific runbooks above
4. If MWAA environment is unhealthy: check MWAA CloudWatch metrics for environment status

---

## 4. Daily Health Checks

Run these queries each morning to verify the previous night's pipeline:

```sql
-- 1. Confirm yesterday's partition loaded
SELECT event_date, COUNT(*) AS event_count,
       SUM(net_revenue) AS total_revenue,
       SUM(CASE WHEN is_fraud_flag THEN 1 ELSE 0 END) AS fraud_events
FROM dimensional.fact_events
WHERE event_date = CURRENT_DATE - 1
GROUP BY 1;

-- 2. Check ETL audit log for duration trends
SELECT partition_date, status, rows_merged_fact,
       duration_seconds, error_message
FROM staging.etl_audit_log
WHERE start_time > CURRENT_TIMESTAMP - INTERVAL '7 days'
ORDER BY partition_date DESC;

-- 3. Check for SCD2 dimension updates
SELECT COUNT(*) AS total_users,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_users,
       SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS historical_versions
FROM dimensional.dim_user;

-- 4. Verify analytics aggregate freshness
SELECT MAX(refreshed_at) AS last_refresh,
       DATEDIFF(minute, MAX(refreshed_at), CURRENT_TIMESTAMP) AS minutes_ago
FROM analytics.daily_revenue_summary;
```

---

## 5. Maintenance Procedures

### Rotate Secrets Immediately

```bash
aws secretsmanager rotate-secret \
  --profile dataeng-admin \
  --secret-id datalake/redshift/etl-user-prod \
  --rotate-immediately
```

### Reprocess a Failed Partition

```bash
# Trigger DAG run for a specific past date via Airflow CLI (via MWAA API)
curl -X POST \
  "https://<MWAA_URL>/api/v1/dags/cross_account_serverless_etl/dagRuns" \
  -H "Authorization: Bearer $WEB_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "conf": {"partition_date": "2026-04-28"},
    "logical_date": "2026-04-28T02:00:00Z"
  }'
```

### Vacuum and Analyse Redshift

```sql
-- Run manually if auto-vacuum is behind after a large backfill
VACUUM DELETE ONLY dimensional.fact_events;
VACUUM DELETE ONLY dimensional.dim_user;
ANALYZE dimensional.fact_events;
ANALYZE dimensional.dim_user;
ANALYZE dimensional.dim_product;
```

### Update Glue Worker Type (Without Redeployment)

Change the Airflow Variable in Secrets Manager to switch worker types dynamically:

```bash
aws secretsmanager put-secret-value \
  --profile dataeng-admin \
  --secret-id "airflow/variables/glue_worker_type" \
  --secret-string '"G.2X"'

aws secretsmanager put-secret-value \
  --profile dataeng-admin \
  --secret-id "airflow/variables/glue_num_workers" \
  --secret-string '"20"'
```

The next DAG run picks up the new values automatically.
