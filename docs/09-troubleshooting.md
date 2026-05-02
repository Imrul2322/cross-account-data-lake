# Troubleshooting Guide

This guide covers the most common failure patterns, their root causes, diagnostic commands, and resolution steps.

---

## 1. Cross-Account Access Failures

### 1.1 `AccessDenied` on S3 — Glue Job

**Symptom:**
```
An error occurred (AccessDenied) when calling the GetObject operation:
User: arn:aws:sts::222222222222:assumed-role/GlueExecutionRole-AccountB/...
is not authorized to perform: s3:GetObject on resource: ...
```

**Root causes and fixes:**

| Root Cause | Diagnosis | Fix |
|---|---|---|
| Account B role ARN mismatch in bucket policy | Compare bucket policy principal ARN vs actual role ARN in IAM | Update bucket policy `Principal` to exact role ARN |
| STS AssumeRole failed silently | Check Glue job logs for `sts.assume_role` call result | Verify `CROSS_ACCOUNT_ROLE` argument and ExternalId in job parameters |
| Wrong ExternalId | CloudTrail shows `AccessDenied` on `sts:AssumeRole` | Match ExternalId in job args with the IAM role trust policy condition |
| Lake Formation blocking | LF returns `AccessDenied` even with valid IAM | Verify LF-Tag grant for the Glue role via `aws lakeformation list-permissions` |

**Diagnostic commands:**
```bash
# Check what permissions the role actually has on the bucket
aws s3api get-bucket-policy \
  --profile central-lake-admin \
  --bucket enterprise-datalake-raw-111111111111-us-east-1 \
  --query Policy --output text | python3 -m json.tool

# Check Lake Formation permissions for the Glue role
aws lakeformation list-permissions \
  --profile central-lake-admin \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::111111111111:role/CrossAccountGlueRole-AccountA
```

---

### 1.2 `sts:AssumeRole` Fails with `AccessDenied`

**Symptom:**
```
botocore.exceptions.ClientError: An error occurred (AccessDenied) when calling
the AssumeRole operation: User: ... is not authorized to perform: sts:AssumeRole
```

**Checklist:**

```
1. Does the Account B execution role have sts:AssumeRole in its IAM policy?
   → Check datalake-b-iam-prod stack; look for AssumeAccountA*Role policy

2. Is the Account A cross-account role trust policy pointing to the exact Account B role ARN?
   → aws iam get-role --role-name CrossAccountGlueRole-AccountA --query Role.AssumeRolePolicyDocument

3. Does the ExternalId in the calling code match the trust policy condition?
   → Compare GLUE_EXTERNAL_ID Airflow variable with trust policy sts:ExternalId value

4. Has the Account A cross-account role been deleted or renamed?
   → aws iam get-role --role-name CrossAccountGlueRole-AccountA (should return the role)
```

---

### 1.3 Lake Formation `AccessDenied` Despite Valid IAM

**Symptom:** IAM allows the action, but the request still fails with `AccessDenied`.

**Explanation:** When Lake Formation is enabled (as in this project), LF permissions are **required in addition to IAM**. Having IAM permission alone is not sufficient.

**Diagnosis:**
```bash
# 1. Verify LF is in "Lake Formation mode" (not IAM-only)
aws lakeformation get-data-lake-settings \
  --profile central-lake-admin \
  --query "DataLakeSettings.CreateTableDefaultPermissions"
# Should return [] (empty) — if it returns IAMAllowedPrincipals, LF mode is off

# 2. Check if the specific table has LF tags assigned
aws lakeformation get-resource-lf-tags \
  --profile central-lake-admin \
  --resource '{"Table": {"DatabaseName": "datalake_raw", "Name": "events"}}'

# 3. Check what principal grants exist for the Glue role
aws lakeformation list-permissions \
  --profile central-lake-admin \
  --principal '{"DataLakePrincipalIdentifier": "arn:aws:iam::111111111111:role/CrossAccountGlueRole-AccountA"}' \
  --resource-type TABLE
```

**Fix:** Run the Lake Formation bootstrap script in dry-run mode first, then without dry-run:
```bash
AWS_PROFILE=central-lake-admin python3 \
  infrastructure/account-a/scripts/setup_lake_formation.py \
  --account-b-id 222222222222 \
  --s3-stack-name datalake-a-s3-prod \
  --iam-stack-name datalake-a-iam-prod \
  --lf-stack-name datalake-a-lakeformation-prod \
  --region us-east-1
```

---

## 2. Glue ETL Job Failures

### 2.1 Job Fails with `OutOfMemoryError`

**Symptom:**
```
java.lang.OutOfMemoryError: Java heap space
ExecutorLostFailure (executor X exited caused by one of the running tasks)
```

**Root cause:** The job is running with G.1X workers but the workload requires more memory (e.g. a large stateful join, unbounded window function, or very wide Parquet files).

**Fix:**
```bash
# Switch to G.2X workers for this job
aws secretsmanager put-secret-value \
  --profile dataeng-admin \
  --secret-id "airflow/variables/glue_worker_type" \
  --secret-string '"G.2X"'
```

Alternatively, diagnose whether the memory issue is in the join:
- If the product dimension table is > 50 MB: disable broadcast join (`spark.sql.autoBroadcastJoinThreshold = -1`) and allow sort-merge
- If window functions span many partitions: add `PARTITION BY` on a narrower column to reduce partition size

---

### 2.2 Job Produces Zero Output Records

**Symptom:** Glue job completes successfully but staging bucket has zero-byte Parquet files.

**Diagnostic sequence:**
```
1. Check push_down_predicate matches the actual partition path on S3
   → aws s3 ls s3://raw-bucket/raw/events/year=2026/month=05/day=01/ --profile central-lake-admin

2. Check if the Glue Crawler updated the partition BEFORE the ETL job ran
   → aws glue get-partition --database-name datalake_raw --table-name events \
        --partition-values '["2026", "05", "01"]' --profile dataeng-admin

3. Check the Glue Data Catalog partition values format
   → The push_down_predicate must use the exact data types as registered by the crawler
      (string vs integer partition values is a common mismatch)

4. Check DQ quarantine — all records may have failed validation
   → aws s3 ls s3://staging-bucket/quarantine/events/ --recursive --profile dataeng-admin
```

---

### 2.3 Glue Job Bookmark Not Advancing

**Symptom:** The same records are reprocessed on every run.

**Fix:**
```bash
# Reset bookmark for a specific job (forces full reprocess on next run)
aws glue reset-job-bookmark \
  --profile dataeng-admin \
  --job-name raw-to-staging-etl

# Or reset to a specific run ID
aws glue reset-job-bookmark \
  --profile dataeng-admin \
  --job-name raw-to-staging-etl \
  --run-id <specific-run-id>
```

**Prevention:** Ensure `--job-bookmark-option: job-bookmark-enable` is set in Glue job default arguments, not overridden to `disable` in the DAG.

---

## 3. Redshift Serverless Issues

### 3.1 Stored Procedure Fails Mid-Execution

**Symptom:** `RedshiftDataOperator` polls to `FAILED` status.

**Diagnosis:**
```bash
# Get the statement ID from Airflow task logs, then describe it
aws redshift-data describe-statement \
  --profile dataeng-admin \
  --id <statement-id>

# Check the error message
aws redshift-data describe-statement \
  --profile dataeng-admin \
  --id <statement-id> \
  --query "Error" --output text
```

**Then check the audit log in Redshift:**
```sql
SELECT * FROM staging.etl_audit_log
WHERE partition_date = '2026-05-01'
  AND status = 'FAILED'
ORDER BY start_time DESC
LIMIT 1;
```

**Common causes:**

| Error Message | Root Cause | Fix |
|---|---|---|
| `relation "staging.events_..." does not exist` | Staging table name doesn't match DAG template | Check `macros.ds_format` pattern in DAG SQL |
| `ERROR: Merge target table dimensional.fact_events... invalid` | Redshift MERGE syntax incompatibility | Verify Redshift version supports MERGE (GA since 2023) |
| `ERROR: Vacuum is already running` | Concurrent VACUUM from previous run | Wait for VACUUM to complete; re-run DAG |
| `ERROR: insufficient privilege` | `etl_service_user` lacks permission on new table | Re-run `ALTER DEFAULT PRIVILEGES` grant from `setup_redshift.sql` |

---

### 3.2 UNLOAD Fails with Cross-Account S3 Error

**Symptom:**
```
ERROR: S3ServiceException: Access Denied, HTTP error code 403
```

**Checklist:**
```
1. Verify the IAM_ROLE chain in the UNLOAD statement is correct:
   'arn:aws:iam::B:role/RedshiftServerlessRole-AccountB,
    arn:aws:iam::A:role/CrossAccountRedshiftRole-AccountA'
   (order matters — left role is assumed first, then chains to right role)

2. Verify the Account A analytics bucket policy allows RedshiftServerlessRole-AccountB
   → aws s3api get-bucket-policy --bucket enterprise-datalake-analytics-... --profile central-lake-admin

3. Verify the KMS key policy allows the Redshift role to GenerateDataKey
   → aws kms get-key-policy --key-id alias/datalake-prod --policy-name default --profile central-lake-admin

4. Verify Enhanced VPC Routing is enabled on the Redshift Workgroup
   → Redshift console → Workgroups → datalake-wg → Configuration
   Enhanced VPC routing must be ON for private S3 access

5. Verify the S3 Gateway VPC endpoint covers the Redshift subnet route table
   → EC2 console → Endpoints → s3 gateway → check Route Tables tab includes Redshift private RT
```

---

### 3.3 Redshift Queries Slower Than Expected

**Diagnosis:**
```sql
-- Check if statistics are stale
SELECT schemaname, tablename,
       stats_off,                          -- > 10 means stale stats
       pct_empty                           -- > 5% means VACUUM needed
FROM svv_table_info
WHERE schemaname IN ('dimensional', 'staging')
ORDER BY stats_off DESC;

-- Check for missing sort key benefit (large unsorted region)
SELECT trim(name) AS table_name,
       unsorted,                           -- % of table that is unsorted
       stats_off
FROM svv_table_info
WHERE unsorted > 10
ORDER BY unsorted DESC;
```

**Fix:**
```sql
-- Rebuild statistics
ANALYZE dimensional.fact_events;

-- Reclaim space and resort
VACUUM SORT ONLY dimensional.fact_events;
```

---

## 4. MWAA / Airflow Issues

### 4.1 DAG Not Appearing in MWAA UI

**Cause:** DAG file has a syntax error, import error, or the requirements package is missing.

**Diagnosis:**
```bash
# Check DAG processing logs
aws logs filter-log-events \
  --log-group-name "airflow-datalake-orchestration-DAGProcessing" \
  --filter-pattern "ERROR" \
  --start-time $(date -d "30 minutes ago" +%s)000

# Common errors:
# - ModuleNotFoundError: apache-airflow-providers-amazon not in requirements.txt
# - SyntaxError: Python syntax issue in DAG file
# - ImportError: circular import or missing dependency
```

**Fix:** Correct the error, re-upload the DAG file, and wait up to 2 minutes for the scheduler to re-parse.

---

### 4.2 Airflow Variable Returns Empty / None

**Symptom:** `Variable.get("account_a_raw_bucket")` returns `None` or throws `KeyError`.

**Cause:** The secret `airflow/variables/account_a_raw_bucket` doesn't exist in Secrets Manager or the MWAA execution role lacks `secretsmanager:GetSecretValue`.

**Diagnosis:**
```bash
# Verify secret exists
aws secretsmanager describe-secret \
  --profile dataeng-admin \
  --secret-id "airflow/variables/account_a_raw_bucket"

# Verify MWAA role can read it
aws secretsmanager get-secret-value \
  --profile dataeng-admin \
  --secret-id "airflow/variables/account_a_raw_bucket"

# Check secrets backend config in MWAA
aws mwaa get-environment \
  --profile dataeng-admin \
  --name datalake-orchestration \
  --query "Environment.AirflowConfigurationOptions"
```

---

### 4.3 S3KeySensor Times Out After 6 Hours

**Symptom:** `wait_for_raw_partition` task is marked `FAILED` with timeout message.

**Meaning:** The upstream system did not deliver data within the 6-hour SLA window.

**Actions:**
1. Contact the upstream data team to confirm delivery status
2. If data is coming but delayed: temporarily increase `timeout` in the sensor (update Airflow variable or DAG code)
3. If data was lost upstream: trigger a manual re-delivery, then re-run the DAG for that date

---

## 5. Infrastructure / CloudFormation Issues

### 5.1 Stack Fails with `Export not found`

**Symptom:**
```
Export datalake-a-s3-prod-RawDataBucket is not found
```

**Cause:** A dependent stack is deployed before the stack that exports the value.

**Fix:** Deploy stacks in the exact order specified in [Deployment Guide §3](./07-deployment.md). The `deploy.sh` script handles this automatically.

---

### 5.2 MWAA Stack Creation Times Out

**Symptom:** CloudFormation stack creation exceeds timeout and rolls back.

**Cause:** MWAA environment creation can take up to 30 minutes. CloudFormation's default timeout may be too short.

**Fix:** Re-deploy with explicit timeout:
```bash
aws cloudformation deploy \
  --timeout-in-minutes 60 \
  ...other args...
```

---

### 5.3 Lake Formation `AlreadyExistsException` on Bootstrap

**Symptom:** Lake Formation bootstrap Python script errors with `AlreadyExistsException`.

**Meaning:** The LF-Tags or permissions already exist from a previous run. The script is idempotent — it catches `AlreadyExistsException` and proceeds. If the script aborts on this error, check for an unhandled exception in the script.

**Fix:** This is not an error condition. The script should catch and continue. If it doesn't, re-run after fixing the exception handler.

---

## 6. Quick Diagnostic Commands

```bash
# --- Account A ---
# List all LF tag grants
aws lakeformation list-permissions --profile central-lake-admin

# Check S3 bucket versioning
aws s3api get-bucket-versioning \
  --bucket enterprise-datalake-raw-111111111111-us-east-1 \
  --profile central-lake-admin

# --- Account B ---
# Check Glue job last run status
aws glue get-job-runs \
  --profile dataeng-admin \
  --job-name raw-to-staging-etl \
  --max-results 5 \
  --query "JobRuns[*].{Id:Id,Status:JobRunState,Start:StartedOn,Duration:ExecutionTime}"

# Check Redshift workgroup status
aws redshift-serverless get-workgroup \
  --profile dataeng-admin \
  --workgroup-name datalake-wg \
  --query "workgroup.status"

# Check MWAA environment health
aws mwaa get-environment \
  --profile dataeng-admin \
  --name datalake-orchestration \
  --query "Environment.Status"

# Check Secrets Manager secret rotation status
aws secretsmanager describe-secret \
  --profile dataeng-admin \
  --secret-id datalake/redshift/etl-user-prod \
  --query "{LastRotated:LastRotatedDate,NextRotation:NextRotationDate,RotationEnabled:RotationEnabled}"
```
