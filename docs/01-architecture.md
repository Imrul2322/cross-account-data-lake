# Architecture Overview

## 1. Purpose and Motivation

Enterprise data platforms must balance three competing concerns: **operational agility** (teams can build quickly), **data governance** (sensitive data is never exposed to unauthorised parties), and **cost efficiency** (compute resources scale with actual workload, not worst-case provisioning).

A single-account architecture fails all three. Any developer with S3 read permissions can access raw production data. A misconfigured Glue job can overwrite the source of truth. There is no natural billing boundary between departments.

This project implements a **dual-account Data Lakehouse** pattern that physically segregates the storage plane from the compute plane. The architecture follows AWS Well-Architected Framework pillars and implements **zero-trust networking** through explicit IAM role chains, **attribute-based access control** through Lake Formation LF-Tags, and **serverless billing** through Glue, MWAA, and Redshift Serverless.

---

## 2. Account Topology

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│  AWS ORGANIZATION                                                               │
│                                                                                 │
│  ┌──────────────────────────────────────┐  ┌──────────────────────────────────┐ │
│  │  ACCOUNT A — Central Data Lake       │  │  ACCOUNT B — Data Engineering    │ │
│  │  (Storage Plane)                     │  │  (Compute Plane)                 │ │
│  │                                      │  │                                  │ │
│  │  • All raw, staging, analytics data  │  │  • All compute: Glue, MWAA,      │ │
│  │  • Glue Data Catalog (metadata)      │  │    Redshift Serverless            │ │
│  │  • Lake Formation (access control)   │  │  • No persistent data storage    │ │
│  │  • KMS CMK (encryption)              │  │  • Credentials via Secrets Mgr   │ │
│  │  • No compute resources              │  │  • Private VPC networking        │ │
│  └──────────────────────────────────────┘  └──────────────────────────────────┘ │
│                    │                                        │                   │
│                    └──────── VPC Peering ───────────────────┘                   │
│                    └──── STS AssumeRole (with ExternalId) ──┘                   │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### Why Two Accounts?

| Risk | Single Account | Dual Account |
|---|---|---|
| Developer accidentally deletes raw data | Possible — shared permissions | Impossible — Account B has no write access to raw bucket |
| Rogue ETL job reads sensitive columns | Possible — broad IAM policies | Prevented — Lake Formation TBAC column-level grants |
| Billing separation by function | Not possible | Natural — each account has isolated cost explorer |
| Blast radius of a security incident | Entire data lake exposed | Limited to the compromised account only |
| Regulatory audit trail | Mixed compute + storage logs | Clean separation of access logs per account |

---

## 3. Full System Architecture Diagram

```
ACCOUNT A (Central Data Lake — Storage Plane)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  Upstream Systems (ERP, CRM, IoT)
       │
       │  (direct S3 put / Kinesis / DMS)
       ▼
  ┌────────────────────────────────────────────────────┐
  │  S3 Raw Bucket                                     │
  │  enterprise-datalake-raw-<acct>-<region>           │
  │                                                    │
  │  Hive Layout:                                      │
  │  raw/events/year=2026/month=05/day=01/             │
  │    ├── part-00000.parquet                          │
  │    ├── part-00001.parquet                          │
  │    └── _SUCCESS                    ← trigger file  │
  │                                                    │
  │  Encryption: KMS CMK (alias/datalake-prod)         │
  │  Versioning: Enabled                               │
  │  Lifecycle: IA @ 90d → Glacier @ 365d              │
  └────────────────────────────────────────────────────┘
       │                          ▲
       │ (LF credential vending)  │ (UNLOAD output)
       ▼                          │
  ┌──────────────────────────────────────────────────────────────────────┐
  │  AWS Lake Formation                                                  │
  │  ┌────────────────────────────────────────────────────────────────┐  │
  │  │  LF-Tag Ontology                                               │  │
  │  │  Confidential:    True | False                                │  │
  │  │  Department:      Marketing | Finance | Engineering | HR ...  │  │
  │  │  DataQuality:     Raw | Validated | Curated | Certified       │  │
  │  │  RetentionPolicy: Short | Standard | Long | Indefinite        │  │
  │  └────────────────────────────────────────────────────────────────┘  │
  │  ┌────────────────────────────────────────────────────────────────┐  │
  │  │  Glue Data Catalog (metadata layer)                            │  │
  │  │  ├── Database: datalake_raw      (DataQuality=Raw)            │  │
  │  │  ├── Database: datalake_staging  (DataQuality=Validated)      │  │
  │  │  └── Database: datalake_analytics (DataQuality=Certified)     │  │
  │  └────────────────────────────────────────────────────────────────┘  │
  └──────────────────────────────────────────────────────────────────────┘
       │
       │  Cross-account IAM roles (STS AssumeRole + ExternalId)
       │
━━━━━━━│━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
       │
ACCOUNT B (Data Engineering — Compute Plane)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

  ┌─────────────────────────── VPC 10.1.0.0/16 ──────────────────────────────┐
  │                                                                           │
  │  ┌─────────────────────────────────┐  ┌──────────────────────────────┐   │
  │  │  MWAA Private Subnets           │  │  Redshift Private Subnets    │   │
  │  │  AZ-a: 10.1.0.0/24             │  │  AZ-a: 10.1.2.0/24           │   │
  │  │  AZ-b: 10.1.1.0/24             │  │  AZ-b: 10.1.3.0/24           │   │
  │  │                                 │  │                              │   │
  │  │  ┌──────────────────────────┐   │  │  ┌────────────────────────┐  │   │
  │  │  │  Amazon MWAA             │   │  │  │  Redshift Serverless   │  │   │
  │  │  │  (Airflow 2.9)           │   │  │  │  Namespace: datalake-ns│  │   │
  │  │  │  Scheduler × 2 (HA)      │   │  │  │  Workgroup: datalake-wg│  │   │
  │  │  │  Workers: 1-10 (auto)    │   │  │  │  BaseRPU: 32 (512 GB)  │  │   │
  │  │  │  Class: mw1.medium       │◄──┼──┼──│  Port: 5439            │  │   │
  │  │  │  Secrets Backend: SM     │   │  │  │  Enhanced VPC routing  │  │   │
  │  │  └──────────────────────────┘   │  │  └────────────────────────┘  │   │
  │  │          │                      │  │                              │   │
  │  │          │ triggers             │  └──────────────────────────────┘   │
  │  │          ▼                      │                                     │
  │  │  ┌──────────────────────────┐   │                                     │
  │  │  │  AWS Glue (PySpark)      │   │                                     │
  │  │  │  Job: raw-to-staging-etl │   │                                     │
  │  │  │  Workers: G.1X × 10      │   │                                     │
  │  │  │  Bookmarks: enabled      │   │                                     │
  │  │  └──────────────────────────┘   │                                     │
  │  └─────────────────────────────────┘                                     │
  │                                                                           │
  │  ┌────────────────────────────────────────────────────────────────────┐   │
  │  │  VPC Endpoints (private connectivity — no NAT charges)             │   │
  │  │  • S3 (Gateway)          • AWS Glue (Interface)                    │   │
  │  │  • Secrets Manager (Interface)  • KMS (Interface)                 │   │
  │  └────────────────────────────────────────────────────────────────────┘   │
  │                                                                           │
  │  ┌────────────────────────────────────────────────────────────────────┐   │
  │  │  AWS Secrets Manager                                               │   │
  │  │  datalake/redshift/admin-prod        (30-day auto-rotation)       │   │
  │  │  datalake/redshift/etl-user-prod     (30-day auto-rotation)       │   │
  │  │  airflow/connections/redshift_default                             │   │
  │  │  airflow/variables/account_a_raw_bucket                          │   │
  │  └────────────────────────────────────────────────────────────────────┘   │
  │                                                                           │
  └───────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Data Flow — End to End

### Stage 1 — Data Ingestion (External)

Raw data arrives in Account A's S3 Raw bucket from upstream operational systems (ERP, CRM, IoT platforms, CDC pipelines). The data is written in Parquet format partitioned by `year/month/day`. When a partition is complete, the upstream writer creates a `_SUCCESS` marker file.

Account A has **no compute resources**. Upstream systems either write directly to S3 using IAM credentials scoped to the raw bucket prefix, or use services such as AWS DMS, Kinesis Data Firehose, or AWS DataSync.

### Stage 2 — Sensor Detection (MWAA, Account B)

The Airflow `S3KeySensor` in Account B polls Account A's raw bucket every 5 minutes using the `MWAAExecutionRole-AccountB` which is permitted by the Account A bucket policy and assumes `CrossAccountMWAARole-AccountA` for scoped access. The sensor looks for the `_SUCCESS` marker file at the Hive-partitioned path for the current execution date.

The sensor runs in `reschedule` mode — it releases its worker slot between polls so MWAA does not consume a worker slot for the entire 6-hour timeout window.

### Stage 3 — Schema Catalogue Update (Glue Crawler)

Once the sensor detects the `_SUCCESS` file, the `GlueCrawlerOperator` triggers the Glue Crawler. The crawler scans the new S3 partition, infers the schema from Parquet column statistics, and updates the Glue Data Catalog in Account A with any new partition entries or schema changes.

This step is critical — the Glue ETL job reads the source via the Data Catalog, not directly from S3. Without the crawler running first, the new partition is invisible to the ETL job.

### Stage 4 — PySpark ETL Transformation (Glue, Account B)

The `GlueJobOperator` invokes `raw_to_staging_etl.py`. The Glue job:

1. Calls `sts:AssumeRole` against `CrossAccountGlueRole-AccountA` with the configured `ExternalId`
2. Injects the temporary credentials into Spark's Hadoop S3A filesystem configuration
3. Reads the raw partition via the Glue Data Catalog (honouring LF-Tag column grants)
4. Enforces the canonical schema using `ApplyMapping`
5. Validates data quality, routing failing rows to a quarantine prefix
6. Applies business transformations (deduplication, currency normalisation, revenue calculation)
7. Joins against a product dimension for enrichment
8. Writes clean Parquet to Account A's Staging bucket
9. Registers the new partition in the Glue Data Catalog

### Stage 5 — Dimensional Load (Redshift Serverless, Account B)

The `RedshiftDataOperator` invokes the `sp_merge_events_to_dimensional` stored procedure via the Redshift Data API (asynchronous — no persistent JDBC connection is held). The procedure:

1. Upserts a `dim_date` row for the partition date
2. Applies SCD Type 2 logic to `dim_user` (tracks country/channel changes over time)
3. Applies SCD Type 2 logic to `dim_product` (tracks name/category changes)
4. Executes a Redshift MERGE into `fact_events` (idempotent upsert on `record_id`)
5. Refreshes the `analytics.daily_revenue_summary` aggregate table
6. Runs VACUUM and ANALYZE to maintain query performance
7. Writes a row to `staging.etl_audit_log`

### Stage 6 — Analytics Export (Redshift → Account A S3)

The `RedshiftDataOperator` executes an `UNLOAD` SQL statement that:

1. Queries `dimensional.fact_events` joined to dimension tables for the partition date
2. Computes pre-aggregated business metrics (revenue, fraud rate, order volume)
3. Writes compressed Parquet files to Account A's Analytics bucket using an IAM role chain (`RedshiftServerlessRole-AccountB` → `CrossAccountRedshiftRole-AccountA`)

The Analytics bucket is the **consumption layer** — BI tools, QuickSight, or Athena query this bucket without needing any access to the raw or staging layers.

---

## 5. Medallion Architecture Mapping

The project implements a three-tier **Medallion Architecture** (Bronze → Silver → Gold):

```
┌──────────────────────┬──────────────────────┬──────────────────────┐
│  BRONZE (Raw)        │  SILVER (Staging)     │  GOLD (Analytics)    │
│  datalake_raw        │  datalake_staging     │  datalake_analytics  │
├──────────────────────┼──────────────────────┼──────────────────────┤
│  Immutable           │  Cleaned + validated  │  Aggregated + curated│
│  Source of truth     │  Schema enforced      │  Business-ready      │
│  Hive partitioned    │  Deduped              │  Dimensional model   │
│  No transformation   │  DQ checked           │  Star schema         │
│  LF: Confidential=T  │  LF: Validated        │  LF: Certified       │
│  Retention: Long     │  Retention: Short     │  Retention: Standard │
└──────────────────────┴──────────────────────┴──────────────────────┘
        Account A               Account A              Account A
        (written by             (written by            (written by
         upstream)               Glue, Acct B)          Redshift, Acct B)
```

---

## 6. Networking Architecture

### VPC Design (Account B)

```
VPC: 10.1.0.0/16
│
├── Public Subnets (NAT Gateways live here)
│   ├── AZ-a: 10.1.4.0/24  → Internet Gateway → Public internet
│   └── AZ-b: 10.1.5.0/24  → Internet Gateway → Public internet
│
├── MWAA Private Subnets
│   ├── AZ-a: 10.1.0.0/24  → NAT GW 1 → PyPI, AWS public APIs
│   └── AZ-b: 10.1.1.0/24  → NAT GW 2 → PyPI, AWS public APIs
│
└── Redshift Private Subnets
    ├── AZ-a: 10.1.2.0/24  → NAT GW 1 → (rarely needed)
    └── AZ-b: 10.1.3.0/24  → NAT GW 1 → (rarely needed)
```

### VPC Endpoints (Avoiding NAT Charges)

| Endpoint | Type | Purpose |
|---|---|---|
| `com.amazonaws.<region>.s3` | Gateway (free) | All S3 reads/writes — eliminates NAT data charges on high-volume ETL |
| `com.amazonaws.<region>.secretsmanager` | Interface | Airflow secret resolution without public internet |
| `com.amazonaws.<region>.glue` | Interface | Glue Data Catalog API calls from MWAA |
| `com.amazonaws.<region>.kms` | Interface | KMS decrypt for CMK-encrypted S3 objects |

### VPC Peering

A VPC Peering connection between Account B's VPC and Account A's VPC (if Account A has a VPC-based resource) enables direct private routing. Route tables in Account B are updated to direct Account A CIDR-bound traffic through the peering connection rather than the NAT Gateway.

```
MWAA worker (10.1.0.5) → wants to reach Redshift in 10.0.2.15 (Account A)
Route table lookup: 10.0.0.0/16 → pcx-0abc123def (peering connection)
Traffic travels privately — never hits internet
```

### Security Group Rules

| Security Group | Inbound | Outbound |
|---|---|---|
| `mwaa-sg` | Self-reference (all ports, all protocols) — intra-cluster | All traffic (NAT/VPC endpoints) |
| `redshift-sg` | TCP 5439 from `mwaa-sg` only | All traffic |
| `vpce-sg` | TCP 443 from `mwaa-sg` and `redshift-sg` | All traffic |

---

## 7. Technology Stack Summary

| Layer | Service | Purpose |
|---|---|---|
| Storage | Amazon S3 | Immutable data lake storage, Hive-partitioned Parquet |
| Encryption | AWS KMS | Customer-managed key (CMK) for envelope encryption |
| Metadata | AWS Glue Data Catalog | Schema registry, partition management |
| Governance | AWS Lake Formation | TBAC, column-level security, credential vending |
| ETL | AWS Glue (PySpark) | Serverless Apache Spark transformations |
| Orchestration | Amazon MWAA (Airflow) | DAG scheduling, operator chaining, sensor polling |
| Warehouse | Amazon Redshift Serverless | Dimensional modelling, stored procedures, UNLOAD |
| Secrets | AWS Secrets Manager | Credential storage, auto-rotation, VPC delivery |
| Networking | Amazon VPC | Private subnets, NAT GWs, VPC endpoints, peering |
| IaC | AWS CloudFormation | Declarative, repeatable infrastructure provisioning |
| Monitoring | Amazon CloudWatch | Metrics, alarms, log groups per pipeline component |
| IAM | AWS IAM | Role-based trust policies, STS credential vending |
