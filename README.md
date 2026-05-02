# Cross-Account Serverless Data Lake Orchestration (AWS)

An enterprise-grade, multi-account Data Lakehouse demonstrating **zero-trust security**, **Tag-Based Access Control (TBAC)** via AWS Lake Formation, and fully serverless ETL orchestration using AWS Glue, Amazon MWAA (Airflow), and Amazon Redshift Serverless.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  ACCOUNT A — Central Data Lake (Storage Plane)                              │
│                                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐                      │
│  │  S3 Raw      │  │  S3 Staging  │  │  S3 Analytics│  ← Hive partitioned  │
│  │  (year/mo/dy)│  │  (year/mo/dy)│  │  (UNLOAD)    │    Parquet + KMS CMK │
│  └──────────────┘  └──────────────┘  └──────────────┘                      │
│         │                 │                 ↑                               │
│  ┌──────────────────────────────────────────────────────────────────────┐   │
│  │  AWS Lake Formation  (TBAC — LF-Tags override IAM-only access)       │   │
│  │  Tags: Confidential | Department | DataQuality | RetentionPolicy     │   │
│  └──────────────────────────────────────────────────────────────────────┘   │
│  ┌───────────────────────────────────────────────────────────────────┐      │
│  │  Glue Data Catalog: datalake_raw | datalake_staging | datalake_analytics│
│  └───────────────────────────────────────────────────────────────────┘      │
│                                                                             │
│  IAM: CrossAccountGlueRole | CrossAccountMWAARole | CrossAccountRedshiftRole│
└─────────────────────────────────────────────────────────────────────────────┘
         │  VPC Peering + STS AssumeRole (ExternalId)  │
         ▼                                             ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  ACCOUNT B — Data Engineering (Compute Plane)                               │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │  VPC (10.1.0.0/16)                                                  │    │
│  │  ┌─────────────────────┐     ┌─────────────────────────────────┐   │    │
│  │  │  MWAA Private Nets  │     │  Redshift Private Nets          │   │    │
│  │  │  (10.1.0-1.0/24)    │     │  (10.1.2-3.0/24)               │   │    │
│  │  └─────────────────────┘     └─────────────────────────────────┘   │    │
│  │  VPC Endpoints: S3 (Gateway), SecretsManager, Glue, KMS (Interface)│    │
│  └─────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
│  ┌───────────────────────────────────────────────────┐                      │
│  │  Amazon MWAA (Airflow 2.9)                        │                      │
│  │  Secrets Backend: AWS Secrets Manager             │                      │
│  │  DAG: cross_account_serverless_etl                │                      │
│  │                                                   │                      │
│  │  S3KeySensor ─► GlueCrawler ─► GlueJob           │                      │
│  │      ─► RedshiftDataOperator ─► UNLOAD to S3     │                      │
│  └───────────────────────────────────────────────────┘                      │
│                                                                             │
│  ┌─────────────────────┐   ┌────────────────────────────────────────────┐   │
│  │  AWS Glue (PySpark) │   │  Redshift Serverless (32 RPU base)        │   │
│  │  G.2X / G.1X / G.025X   │  Schemas: staging | dimensional | analytics│  │
│  │  Worker type per DPU│   │  Stored Proc: sp_merge_events_to_dimensional│  │
│  └─────────────────────┘   │  Materialized View: mv_daily_fraud_summary │   │
│                            └────────────────────────────────────────────┘   │
│                                                                             │
│  Secrets Manager: datalake/redshift/admin | datalake/redshift/etl-user     │
│                   airflow/connections/redshift_default                      │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Project Structure

```
cross-account-data-lake/
├── infrastructure/
│   ├── account-a/                        # Central Data Lake account
│   │   ├── cloudformation/
│   │   │   ├── s3-buckets.yaml           # Raw, Staging, Analytics buckets + KMS
│   │   │   ├── iam-roles.yaml            # CrossAccount{Glue,MWAA,Redshift}Role
│   │   │   └── lake-formation.yaml       # TBAC tags, DB registrations, principal grants
│   │   └── scripts/
│   │       └── setup_lake_formation.py   # Lake Formation bootstrap (run post-deploy)
│   └── account-b/                        # Data Engineering account
│       ├── cloudformation/
│       │   ├── vpc.yaml                  # VPC, subnets, NAT GWs, VPC endpoints
│       │   ├── vpc-peering.yaml          # VPC Peering + route table entries
│       │   ├── iam-roles.yaml            # Glue, MWAA, Redshift execution roles
│       │   ├── secrets-manager.yaml      # Redshift credentials + Airflow secrets
│       │   ├── redshift-serverless.yaml  # Namespace + Workgroup (Enhanced VPC routing)
│       │   └── mwaa.yaml                 # MWAA environment (Secrets Manager backend)
│       └── scripts/
│           └── setup_redshift.sql        # DDL: schemas, users, external schemas, dim_date
├── glue/
│   └── jobs/
│       └── raw_to_staging_etl.py         # PySpark: STS assume, schema enforce, DQ, transform
├── airflow/
│   ├── dags/
│   │   └── cross_account_etl_dag.py      # 5-task DAG with branch, sensor, operators
│   └── requirements.txt                  # Pinned MWAA provider dependencies
├── redshift/
│   └── stored_procedures/
│       └── merge_staging_to_dimensional.sql  # DDL + SCD2 MERGE stored procedure
└── scripts/
    ├── deploy.sh                          # End-to-end 11-phase deployment
    └── teardown.sh                        # Reverse-order stack deletion
```

---

## Security Architecture

### Zero-Trust Cross-Account Access

| Component | Mechanism | Notes |
|---|---|---|
| Glue → Account A S3 | `sts:AssumeRole` with `ExternalId` | `CrossAccountGlueRole-AccountA` scoped to specific S3 prefixes |
| MWAA → Account A S3 | `sts:AssumeRole` with `ExternalId` | Read-only; write only to analytics bucket |
| Redshift → Account A S3 | IAM role chain in `UNLOAD ... IAM_ROLE` | Assumes `CrossAccountRedshiftRole-AccountA` at query time |
| Secrets Manager access | VPC Interface endpoint | Credentials never traverse the public internet |
| S3 data encryption | AWS KMS CMK (cross-account key grants) | Key rotation enabled; 30-day pending window |
| Lake Formation TBAC | LF-Tag expressions on principals | Permissions resolve at query time without IAM policy changes |

### Lake Formation Tag Ontology

| Tag Key | Values | Governance Purpose |
|---|---|---|
| `Confidential` | `True`, `False` | PII / sensitive data isolation |
| `Department` | `Marketing`, `Finance`, `Engineering`, `HR`, `Operations`, `Analytics` | Multi-tenant business unit isolation |
| `DataQuality` | `Raw`, `Validated`, `Curated`, `Certified` | Medallion architecture tier access |
| `RetentionPolicy` | `Short`, `Standard`, `Long`, `Indefinite` | Maps to S3 lifecycle rules |

---

## ETL Pipeline — Directed Acyclic Graph

```
dag_start
    │
wait_for_raw_partition          (S3KeySensor — reschedule mode, 5-min poke)
    │
check_partition_readiness       (BranchPythonOperator — cross-account HEAD check)
    │                  │
partition_not_ready   trigger_glue_crawler   (GlueCrawlerOperator — schema inference)
    │                       │
    │                 trigger_glue_etl_job   (GlueJobOperator — PySpark G.1X/G.2X)
    │                       │
    │              merge_staging_to_dimensional  (RedshiftDataOperator — stored proc MERGE)
    │                       │
    │               unload_analytics_to_s3   (RedshiftDataOperator — UNLOAD Parquet)
    │                       │
    │                  log_etl_summary        (PythonOperator — CloudWatch metric)
    │                       │
    └──────────────────► dag_end
```

### Glue Worker Type Selection

| Worker Type | DPU | vCPU | Memory | Use Case |
|---|---|---|---|---|
| `G.2X` | 2 per worker | 16 | 32 GB | Large stateful joins, window functions, complex aggregations |
| `G.1X` | 1 per worker | 4  | 16 GB | Compute-bound transforms, column casting, row filtering |
| `G.025X` | 0.25 per worker | 1 | 4 GB | Continuous streaming micro-batches (CDC), low-volume 24/7 |

---

## Deployment

### Prerequisites

- AWS CLI v2 with named profiles for both accounts
- Python 3.11+ with `boto3` (`pip install boto3`)
- `jq` CLI tool

### Full Deploy

```bash
chmod +x scripts/deploy.sh

./scripts/deploy.sh \
  --account-a-profile  central-lake-admin \
  --account-b-profile  dataeng-admin \
  --account-a-id       111111111111 \
  --account-b-id       222222222222 \
  --region             us-east-1 \
  --environment        prod \
  --redshift-admin-password 'YourSecureP@ss123!'
```

**Preview without making changes:**
```bash
./scripts/deploy.sh ... --dry-run
```

### Post-Deployment Manual Steps

After the automated deployment completes:

1. **Accept VPC Peering** — Go to Account A VPC console and accept the peering connection from Account B.
2. **Add Account A route tables** — In Account A's VPC, add a route for Account B's CIDR (`10.1.0.0/16`) pointing to the peering connection.
3. **Rotate Secrets Manager passwords** — Trigger immediate rotation for `datalake/redshift/etl-user-prod` to replace the generated placeholder password.
4. **Trigger the DAG** — Navigate to the MWAA Airflow UI (URL in deploy output) and trigger `cross_account_serverless_etl` for the desired partition date.

### Teardown

```bash
chmod +x scripts/teardown.sh

./scripts/teardown.sh \
  --account-a-profile central-lake-admin \
  --account-b-profile dataeng-admin \
  --environment prod
```

> **Warning:** S3 buckets have `DeletionPolicy: Retain`. Add `--force-empty-buckets` to permanently delete all data.

---

## Cost Optimization Notes

| Component | Cost Control |
|---|---|
| Redshift Serverless | Base 32 RPU; auto-scales to 256 RPU; set 8 RPU in dev |
| Glue | G.025X for streaming saves ~75% vs. G.1X on 24/7 clusters |
| S3 | INTELLIGENT_TIERING on analytics bucket; Glacier after 1yr on raw |
| MWAA | `mw1.medium` + `reschedule` mode sensors avoid idle worker charges |
| NAT Gateway | VPC endpoints for S3, Glue, KMS, Secrets Manager eliminate data-plane NAT charges |

---

## Monitoring

| CloudWatch Namespace | Metric | Alert Threshold |
|---|---|---|
| `DataLake/ETL` | `RecordsProcessed` | < 1 (empty partition) |
| `DataLake/ETL` | `QuarantinedRecords` | > 1000 (data quality alert) |
| `DataLake/Pipeline` | `DAGRunSuccess` | 0 for 24h (missed SLA) |
| `AmazonMWAA` | `FailedTasks` | > 3 in 5 min |
| `AmazonMWAA` | `QueuedTasks` | > 50 (scale workers) |
| `AWS/Redshift-Serverless` | `ComputeSeconds` | > 720 over 15 min |
