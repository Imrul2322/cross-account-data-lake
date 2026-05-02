# Cross-Account Serverless Data Lake Orchestration — Documentation

**Version:** 1.0.0
**Last Updated:** 2026-05-01
**Environment Targets:** `dev` · `staging` · `prod`
**AWS Services:** S3 · Glue · MWAA · Redshift Serverless · Lake Formation · Secrets Manager · KMS · VPC · CloudFormation · CloudWatch

---

## Table of Contents

| # | Document | Description |
|---|---|---|
| 1 | [Architecture Overview](./01-architecture.md) | Full system design, component relationships, data flow diagrams |
| 2 | [Security Model](./02-security.md) | Zero-trust IAM, cross-account roles, TBAC, encryption, secrets |
| 3 | [Infrastructure Reference](./03-infrastructure.md) | All CloudFormation stacks — parameters, resources, outputs |
| 4 | [ETL Pipeline](./04-etl-pipeline.md) | Glue PySpark job, DPU worker types, transformations, DQ |
| 5 | [Orchestration](./05-orchestration.md) | Airflow DAG, operators, sensors, branching, XCom |
| 6 | [Data Model](./06-data-model.md) | Redshift star schema, SCD Type 2, stored procedures, views |
| 7 | [Deployment Guide](./07-deployment.md) | Prerequisites, step-by-step deploy, post-deploy checklist |
| 8 | [Operations & Monitoring](./08-operations.md) | CloudWatch alarms, dashboards, runbooks, SLA management |
| 9 | [Troubleshooting](./09-troubleshooting.md) | Common failure patterns, diagnostics, remediation steps |
| 10 | [Cost Optimization](./10-cost-optimization.md) | Cost breakdown, optimization strategies, environment sizing |

---

## Quick Reference

### Repository Layout

```
cross-account-data-lake/
├── docs/                              ← You are here
├── infrastructure/
│   ├── account-a/
│   │   ├── cloudformation/
│   │   │   ├── s3-buckets.yaml
│   │   │   ├── iam-roles.yaml
│   │   │   └── lake-formation.yaml
│   │   └── scripts/
│   │       └── setup_lake_formation.py
│   └── account-b/
│       ├── cloudformation/
│       │   ├── vpc.yaml
│       │   ├── vpc-peering.yaml
│       │   ├── iam-roles.yaml
│       │   ├── secrets-manager.yaml
│       │   ├── redshift-serverless.yaml
│       │   └── mwaa.yaml
│       └── scripts/
│           └── setup_redshift.sql
├── glue/
│   └── jobs/
│       └── raw_to_staging_etl.py
├── airflow/
│   ├── dags/
│   │   └── cross_account_etl_dag.py
│   └── requirements.txt
├── redshift/
│   └── stored_procedures/
│       └── merge_staging_to_dimensional.sql
├── scripts/
│   ├── deploy.sh
│   └── teardown.sh
└── README.md
```

### Stack Names (prod)

| Stack | Account | Name |
|---|---|---|
| S3 Buckets | A | `datalake-a-s3-prod` |
| IAM Roles | A | `datalake-a-iam-prod` |
| Lake Formation | A | `datalake-a-lakeformation-prod` |
| VPC | B | `datalake-b-vpc-prod` |
| VPC Peering | B | `datalake-b-vpc-peering-prod` |
| IAM Roles | B | `datalake-b-iam-prod` |
| Secrets Manager | B | `datalake-b-secrets-prod` |
| Redshift Serverless | B | `datalake-b-redshift-prod` |
| MWAA | B | `datalake-b-mwaa-prod` |

### Key ARN Patterns

```
# Cross-account roles (Account A)
arn:aws:iam::<ACCOUNT_A_ID>:role/CrossAccountGlueRole-AccountA
arn:aws:iam::<ACCOUNT_A_ID>:role/CrossAccountMWAARole-AccountA
arn:aws:iam::<ACCOUNT_A_ID>:role/CrossAccountRedshiftRole-AccountA

# Execution roles (Account B)
arn:aws:iam::<ACCOUNT_B_ID>:role/GlueExecutionRole-AccountB
arn:aws:iam::<ACCOUNT_B_ID>:role/MWAAExecutionRole-AccountB
arn:aws:iam::<ACCOUNT_B_ID>:role/RedshiftServerlessRole-AccountB

# S3 Buckets (Account A)
enterprise-datalake-raw-<ACCOUNT_A_ID>-<REGION>
enterprise-datalake-staging-<ACCOUNT_A_ID>-<REGION>
enterprise-datalake-analytics-<ACCOUNT_A_ID>-<REGION>

# Secrets (Account B)
datalake/redshift/admin-prod
datalake/redshift/etl-user-prod
airflow/connections/redshift_default
airflow/variables/account_a_raw_bucket
```

### Daily DAG Schedule

| Time (UTC) | Event |
|---|---|
| 00:00 – 01:00 | Upstream systems land raw data partitions in Account A S3 |
| 02:00 | DAG triggered by MWAA scheduler |
| 02:00 – 08:00 | S3KeySensor polls every 5 min for `_SUCCESS` marker |
| ~02:05 | Glue Crawler updates Data Catalog |
| ~02:10 | Glue PySpark ETL job executes (G.1X, 10 workers) |
| ~03:00 | Redshift stored procedure MERGE completes |
| ~03:15 | Redshift UNLOAD writes analytics Parquet to Account A |
| ~03:20 | DAG marked SUCCESS; CloudWatch metric emitted |

---

## Design Principles

| Principle | Implementation |
|---|---|
| **Physical data isolation** | Raw data locked in Account A; no compute runs there |
| **Least privilege** | Every role scoped to exact S3 prefixes and actions needed |
| **Zero hard-coded secrets** | All credentials in Secrets Manager, resolved at runtime |
| **Immutable raw layer** | S3 versioning + Object Lock prevent raw data mutation |
| **Idempotent pipelines** | MERGE (not INSERT), Glue bookmarks, partition overwrite mode |
| **Schema governance** | Explicit `ApplyMapping` + LF-Tag column grants prevent drift |
| **Cost proportionality** | Worker type matched to workload; serverless billing only on usage |
