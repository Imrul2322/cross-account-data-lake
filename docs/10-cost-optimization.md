# Cost Optimization

## 1. Cost Model Summary

This architecture is built entirely on **pay-per-use serverless services**. There is no baseline compute cost when no data is being processed. The daily pipeline runs for approximately 1.5–2 hours, leaving ~22 hours per day at near-zero cost.

### Monthly Cost Estimate (Production — us-east-1)

The following estimates assume 10 million events per day, ~500 MB raw Parquet per partition.

| Service | Resource | Usage Pattern | Est. Monthly Cost |
|---|---|---|---|
| **Amazon MWAA** | mw1.medium, 2 schedulers, 1-10 workers | 2h active + 22h idle (1 worker) | ~$380 |
| **AWS Glue** | G.1X × 10 workers | 1h/day × 30 days | ~$215 |
| **Redshift Serverless** | 32 RPU base | 1.5h/day active, scales down when idle | ~$290 |
| **Amazon S3** | Raw + Staging + Analytics | 500 GB stored, ~15 GB GET/PUT/day | ~$45 |
| **AWS KMS** | CMK API calls | ~100K calls/day across all services | ~$10 |
| **Secrets Manager** | 4 secrets, rotation Lambdas | Minimal | ~$5 |
| **NAT Gateway** | Data processing (S3 via endpoint, APIs via NAT) | ~5 GB/day through NAT | ~$30 |
| **VPC Endpoints** | Interface endpoints (Secrets Mgr, Glue, KMS) | 4 endpoints × 730h | ~$65 |
| **CloudWatch** | Logs, metrics, alarms | ~20 GB logs/month | ~$15 |
| **Data Transfer** | Cross-account (intra-region) | ~500 MB/day | ~$5 |
| **Total** | | | **~$1,060/month** |

> **Note:** S3 cross-account data transfer within the same AWS Region is $0.00/GB. Cross-region would add ~$0.02/GB.

---

## 2. Cost Levers and Optimisation Strategies

### 2.1 MWAA — Largest Cost Driver

MWAA charges for the environment (webserver + metadata DB) continuously, plus worker hours.

**Current cost drivers:**
- 2 schedulers running 24/7 (HA requirement for production)
- Minimum 1 worker running even at idle

**Optimisation strategies:**

| Strategy | Savings | Trade-off |
|---|---|---|
| **Switch to `mw1.small`** in dev/staging | ~60% on environment cost | Fewer concurrent workers |
| **Reduce to 1 scheduler** in dev/staging | ~30% scheduler cost | No HA — scheduler restart = brief outage |
| **Reduce MinWorkers to 0** | ~$60/month | Cold start delay when first task fires (~2 min) |
| Use `reschedule` mode on all sensors (already done) | Eliminates idle worker hold | Already implemented |

**Dev/staging configuration:**
```yaml
MWAAEnvironmentClass: mw1.small
MinWorkers: 1
MaxWorkers: 5
Schedulers: 1
```

---

### 2.2 AWS Glue — DPU Worker Type

Glue charges per DPU-hour. Worker type selection directly controls cost per run.

| Worker Type | DPU | $/DPU-hour | 10 workers × 1 hour | Scenario |
|---|---|---|---|---|
| G.2X | 2 DPU/worker | $0.44 | $8.80 | Large joins |
| G.1X | 1 DPU/worker | $0.44 | $4.40 | Standard (this project's default) |
| G.025X | 0.25 DPU/worker | $0.44 | $1.10 | Streaming / micro-batch |

**Key optimisations:**

**1. Right-size the number of workers.**
The default is 10 workers for a ~500 MB partition. This is generous. For partitions under 200 MB, 5 workers provide the same throughput.

```bash
# Set in Airflow Variables — takes effect on next run
aws secretsmanager put-secret-value \
  --secret-id "airflow/variables/glue_num_workers" \
  --secret-string '"5"'
```

**2. Enable Glue Auto Scaling (Glue 3.0+).**
Glue can automatically scale workers up and down within a run based on active stages. For pipelines with uneven parallelism (e.g. sequential read → wide shuffle → narrow write), this avoids paying for idle workers during narrow stages.

```python
# Add to Glue job default arguments
"--enable-auto-scaling": "true"
```

**3. Use G.025X for any streaming additions.**
If the architecture is extended to add a continuous CDC stream (e.g. from Kinesis), use G.025X workers. A 24/7 G.1X × 10 = $105/day. G.025X × 10 = $26/day — **75% savings** for the same worker count.

---

### 2.3 Redshift Serverless — RPU Sizing

Redshift Serverless charges for **compute seconds** at the configured Base RPU tier.

| Base RPU | Memory | $/RPU-second | 1.5h active daily | Monthly |
|---|---|---|---|---|
| 8 RPU | 128 GB | $0.000463 | $20 | ~$600 |
| 16 RPU | 256 GB | $0.000463 | $40 | ~$1,200 |
| 32 RPU | 512 GB | $0.000463 | $80 | ~$2,400 |
| 64 RPU | 1 TB | $0.000463 | $159 | ~$4,800 |

> **Note:** Redshift Serverless only charges when queries are actively running. Idle time between jobs = $0.

**Optimisation strategies:**

**1. Use 8 RPU for dev/staging.**
The star schema joins and MERGE operations work fine at 8 RPU for development datasets. Switching from 32 → 8 RPU saves ~75% in dev.

**2. Enable result cache.**
Repeated identical queries (common in BI dashboards) hit the result cache and consume zero RPU.

```sql
-- Verify result cache is enabled
SHOW enable_result_cache_for_session;

-- Check cache hit rate
SELECT result_cache_hit, COUNT(*)
FROM sys_query_history
WHERE start_time > CURRENT_TIMESTAMP - INTERVAL '24 hours'
GROUP BY 1;
```

**3. Avoid SELECT * in stored procedures.**
Selecting all columns reads more data from S3 external schemas, increasing both RPU consumption and cross-account S3 GET costs.

---

### 2.4 Amazon S3 — Storage and Request Costs

**Storage optimisation:**

| Bucket | Strategy | Annual Saving vs Standard |
|---|---|---|
| Raw | IA at 90d → Glacier at 365d | ~70% on data older than 1 year |
| Staging | Expire after 30 days | Eliminates all long-term staging storage cost |
| Analytics | Intelligent-Tiering | 40-68% on data not accessed for 30+ days |

**Request optimisation:**

- Use S3 **Gateway VPC Endpoint** (free) for all S3 reads/writes from Glue and Redshift — eliminates NAT Gateway data processing charges (~$0.045/GB)
- Avoid small file proliferation: the ETL job coalesces to 128 MB files, reducing S3 GET request count for downstream tools

**Compression:**
All output files use **Snappy** compression (default in this project). Snappy reduces file sizes by 50–70% compared to uncompressed Parquet, directly reducing both storage cost and data transfer cost.

---

### 2.5 NAT Gateway — Often Overlooked

NAT Gateway charges $0.045/GB for data processed. For ETL workloads that move hundreds of GBs daily, this can be a significant hidden cost.

**What goes through NAT (and should be eliminated):**
- S3 API calls → **Eliminated** by S3 Gateway VPC Endpoint (free)
- Glue API calls → **Eliminated** by Glue Interface VPC Endpoint
- Secrets Manager calls → **Eliminated** by Secrets Manager Interface VPC Endpoint
- KMS calls → **Eliminated** by KMS Interface VPC Endpoint

**What legitimately needs NAT:**
- Python package downloads from PyPI during Glue job startup (unavoidable, minimal)
- MWAA scheduler calls to external alerting services (email, Slack webhooks)

**With all VPC endpoints in place, NAT costs should be < $10/month** for this architecture.

---

## 3. Environment-Specific Sizing Guide

### Production

```
MWAA:    mw1.medium, 2 schedulers, 1-10 workers
Glue:    G.1X × 10 workers (upgrade to G.2X for heavy join days)
Redshift: 32 RPU base
S3:      Lifecycle as configured (IA, Glacier, Intelligent-Tiering)
```

### Staging

```
MWAA:    mw1.small, 1 scheduler, 1-5 workers
Glue:    G.1X × 5 workers
Redshift: 8 RPU base
S3:      Standard (no lifecycle — data volumes are small)
```

### Development

```
MWAA:    mw1.micro, 1 scheduler, 1-3 workers
Glue:    G.1X × 2 workers
Redshift: 8 RPU base
S3:      Standard, shorter lifecycle (7-day raw expiry)
```

### Estimated Monthly Cost by Environment

| Environment | MWAA | Glue | Redshift | S3+Other | Total |
|---|---|---|---|---|---|
| Production | $380 | $215 | $290 | $175 | **~$1,060** |
| Staging | $180 | $55 | $75 | $30 | **~$340** |
| Development | $90 | $15 | $25 | $10 | **~$140** |

---

## 4. Cost Monitoring

### AWS Cost Anomaly Detection

Configure anomaly detection for the data lake cost category:

```bash
aws ce create-anomaly-monitor \
  --anomaly-monitor '{
    "MonitorName": "DataLakeSpendMonitor",
    "MonitorType": "DIMENSIONAL",
    "MonitorDimension": "SERVICE"
  }'

aws ce create-anomaly-subscription \
  --anomaly-subscription '{
    "SubscriptionName": "DataLakeAlerts",
    "MonitorArnList": ["<monitor-arn>"],
    "Subscribers": [{"Address": "finops@company.com", "Type": "EMAIL"}],
    "Threshold": 50,
    "Frequency": "DAILY"
  }'
```

### CloudWatch Billing Metrics

Set a billing alarm for unexpected cost spikes:

```bash
aws cloudwatch put-metric-alarm \
  --alarm-name "DataLake-MonthlyCostAlert" \
  --metric-name EstimatedCharges \
  --namespace AWS/Billing \
  --statistic Maximum \
  --period 86400 \
  --threshold 1500 \
  --comparison-operator GreaterThanThreshold \
  --alarm-actions arn:aws:sns:<region>:<account>:billing-alerts
```

### Cost Allocation Tags

All resources are tagged with `Environment` and `Service` tags. Enable these as Cost Allocation Tags in the Billing console to track spend per environment and per service component.

```
Tag: Environment = prod | staging | dev
Tag: Service = MWAA | AWSGlue | RedshiftServerless | DataLake
```
