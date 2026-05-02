# Security Model

## 1. Design Philosophy — Zero-Trust

Zero-trust means **no implicit trust is granted based on network location alone**. Every cross-account access request must:

1. Originate from an explicitly named IAM principal
2. Carry a short-lived credential (maximum 1-hour STS token)
3. Include a shared `ExternalId` secret that the receiving role verifies
4. Be authorised by Lake Formation at the data-object level, not just IAM at the API level

This means even if an attacker obtained an Account B IAM role credential, they could not access Account A data without also knowing the `ExternalId` values and having both accounts' permission chains aligned.

---

## 2. IAM Role Architecture

### Cross-Account Role Chain

```
Account B Service            Account A Role                   Account A Resource
─────────────────────        ──────────────────               ─────────────────
GlueExecutionRole-B   ──sts:AssumeRole──► CrossAccountGlueRole-A ──► S3 Raw/Staging
  (trust: glue.amazonaws.com)   (trust: GlueExecutionRole-B)          (bucket policy)

MWAAExecutionRole-B   ──sts:AssumeRole──► CrossAccountMWAARole-A ──► S3 Raw/Analytics
  (trust: airflow.amazonaws.com)  (trust: MWAAExecutionRole-B)        (bucket policy)

RedshiftServerlessRole-B ──AssumeRole──► CrossAccountRedshiftRole-A ──► S3 Analytics
  (trust: redshift.amazonaws.com)  (trust: RedshiftServerlessRole-B)   (bucket policy)
```

### Role Trust Policy Pattern

Every cross-account role in Account A uses this pattern with an `ExternalId` condition:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {
      "AWS": "arn:aws:iam::<ACCOUNT_B_ID>:role/GlueExecutionRole-AccountB"
    },
    "Action": "sts:AssumeRole",
    "Condition": {
      "StringEquals": {
        "sts:ExternalId": "glue-cross-account-prod"
      }
    }
  }]
}
```

**Why ExternalId?** It prevents the [confused deputy problem](https://docs.aws.amazon.com/IAM/latest/UserGuide/confused-deputy.html). If a malicious third party tricked an Account B service into calling `sts:AssumeRole`, it would fail without the correct `ExternalId` — which is only embedded in the Glue job's arguments and the Airflow Variables, never in the role policy itself.

### Permission Scope per Role

#### `CrossAccountGlueRole-AccountA`

| Action | Resource | Justification |
|---|---|---|
| `s3:GetObject`, `s3:GetObjectVersion`, `s3:ListBucket` | Raw bucket | Read raw partition for transformation |
| `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` | Staging bucket | Write cleaned output |
| `kms:Decrypt`, `kms:GenerateDataKey`, `kms:DescribeKey` | Data Lake CMK | Decrypt raw files, encrypt staging output |
| `glue:GetDatabase`, `glue:GetTable`, `glue:CreateTable`, `glue:BatchCreatePartition` | All catalogs | Catalog-based read, partition registration |
| `lakeformation:GetDataAccess` | All | LF credential vending during catalog reads |

#### `CrossAccountMWAARole-AccountA`

| Action | Resource | Justification |
|---|---|---|
| `s3:GetObject`, `s3:ListBucket` | Raw bucket | S3KeySensor polling for `_SUCCESS` marker |
| `s3:PutObject`, `s3:GetObject`, `s3:ListBucket` | Analytics bucket | DAG writes report manifests |
| `kms:Decrypt`, `kms:GenerateDataKey` | Data Lake CMK | Decrypt objects during sensor HEAD requests |
| `glue:StartJobRun`, `glue:GetJobRun`, `glue:StartCrawler`, `glue:GetCrawler` | All | Glue orchestration without entering Account A |

#### `CrossAccountRedshiftRole-AccountA`

| Action | Resource | Justification |
|---|---|---|
| `s3:PutObject`, `s3:GetObject`, `s3:ListBucket` | Analytics bucket `/unload/*` | UNLOAD output path |
| `kms:Decrypt`, `kms:GenerateDataKey` | Data Lake CMK | Encrypt UNLOAD output |

---

## 3. Lake Formation — Tag-Based Access Control (TBAC)

### Why TBAC Over Resource-Based Policies?

Traditional IAM resource-based policies require an administrator to update permissions every time a new table is created. With 50 data teams adding new tables daily, this becomes unmanageable.

TBAC inverts the model: **permissions follow tags, not resource names**. When a new table is created and tagged `DataQuality=Validated`, existing grants on that tag expression automatically include the new table — no policy update required.

```
Traditional model:
  Grant Glue role access to: table_events_2024, table_orders_2024,
  table_events_2025, table_orders_2025 ...  ← grows unbounded

TBAC model:
  Grant Glue role: SELECT WHERE DataQuality IN (Raw, Validated)
                               AND Confidential = False
  ← covers ALL current and future tables matching those tags
```

### LF-Tag Ontology

#### Tag: `Confidential`

| Value | Meaning | Who Can Access |
|---|---|---|
| `True` | Contains PII, financial data, or regulated information | Account A admin roles only; not granted to any Account B role |
| `False` | Non-sensitive, aggregated, or anonymised data | Glue ETL role, Redshift, MWAA (describe only) |

#### Tag: `Department`

| Value | Meaning |
|---|---|
| `Marketing` | Campaign, conversion, and attribution data |
| `Finance` | Revenue, invoicing, and cost data |
| `Engineering` | System metrics and event logs |
| `HR` | Headcount and compensation data (always `Confidential=True`) |
| `Operations` | Logistics, fulfilment, and SLA data |
| `Analytics` | Cross-departmental aggregated reports |

#### Tag: `DataQuality`

| Value | Stage | Description |
|---|---|---|
| `Raw` | Bronze | Immutable, unprocessed source data |
| `Validated` | Silver | Schema-enforced, DQ-checked, deduplicated |
| `Curated` | Silver+ | Business logic applied, enriched |
| `Certified` | Gold | Reviewed, approved for BI consumption |

#### Tag: `RetentionPolicy`

| Value | Retention | S3 Lifecycle |
|---|---|---|
| `Short` | 30 days | Expires after 30 days |
| `Standard` | 1 year | IA at 90 days, Glacier at 365 days |
| `Long` | 7 years | IA at 90 days, Glacier at 365 days, no expiry |
| `Indefinite` | Forever | No lifecycle rule |

### TBAC Permission Matrix

| Principal | DataQuality | Confidential | Permissions |
|---|---|---|---|
| `GlueExecutionRole-AccountB` | Raw, Validated | False only | SELECT, DESCRIBE |
| `GlueExecutionRole-AccountB` | Validated (database) | — | CREATE_TABLE, ALTER, DROP, DESCRIBE |
| `MWAAExecutionRole-AccountB` | Raw, Validated, Certified | — | DESCRIBE only |
| `RedshiftServerlessRole-AccountB` | Certified | — | SELECT, INSERT, DESCRIBE |

### How Lake Formation Credential Vending Works

```
1. Glue job calls Glue Data Catalog API (glue:GetTable)
2. Glue Data Catalog checks Lake Formation for permission
3. Lake Formation evaluates: principal → LF-Tag grant expression → table LF-Tags
4. If permitted: Lake Formation returns temporary vended credentials scoped to the S3 path
5. Glue uses vended credentials to read the S3 objects
6. IAM policy alone is NOT sufficient — Lake Formation must also authorise
```

This is the "credential vending" model. Lake Formation acts as a broker between IAM and S3, ensuring LF permissions are enforced even when a caller has broad S3 IAM permissions.

---

## 4. Encryption

### Data at Rest

| Resource | Encryption | Key |
|---|---|---|
| S3 Raw bucket | SSE-KMS | CMK `alias/datalake-prod` (Account A) |
| S3 Staging bucket | SSE-KMS | CMK `alias/datalake-prod` (Account A) |
| S3 Analytics bucket | SSE-KMS | CMK `alias/datalake-prod` (Account A) |
| Secrets Manager secrets | SSE-KMS | CMK `alias/datalake-secrets-prod` (Account B) |
| Redshift Serverless | SSE-KMS | AWS managed key (Redshift default) |
| Glue job metadata | SSE-S3 | AWS managed key |
| CloudWatch Logs | SSE-KMS | AWS managed key per log group |

### KMS Key Design

**Account A CMK (`alias/datalake-prod`)**

- Key rotation: Enabled (annual automatic rotation)
- Pending deletion window: 30 days
- Cross-account grants:
  - `GlueExecutionRole-AccountB` → Decrypt, GenerateDataKey, DescribeKey
  - `RedshiftServerlessRole-AccountB` → Decrypt, GenerateDataKey, DescribeKey
  - `LakeFormationServiceRole` → Decrypt, GenerateDataKey, DescribeKey
- Root account retains `kms:*` for key administration

**Account B CMK (`alias/datalake-secrets-prod`)**

- Used exclusively for Secrets Manager encryption
- Grants:
  - `MWAAExecutionRole-AccountB` → Decrypt, DescribeKey
  - `secretsmanager.amazonaws.com` (service) → Decrypt, GenerateDataKey (for rotation Lambda)

### Data in Transit

All data moves over TLS 1.2+:

- S3 bucket policies include `Deny` for `aws:SecureTransport: false` — any HTTP request is rejected
- Redshift connections use SSL certificates (enforced by security group to port 5439)
- Secrets Manager VPC endpoint uses HTTPS (port 443) with private DNS resolution
- MWAA to Redshift uses SSL Redshift JDBC driver

---

## 5. Secrets Management

### Secret Hierarchy

```
AWS Secrets Manager (Account B)
│
├── datalake/redshift/admin-prod            ← Admin credentials
│   JSON: { username, password, host, port, database, workgroup }
│   Rotation: 30 days (RedshiftSingleUser Lambda)
│
├── datalake/redshift/etl-user-prod         ← ETL service user credentials
│   JSON: { username, password, host, port, database, workgroup }
│   Rotation: 30 days (RedshiftSingleUser Lambda)
│
├── airflow/connections/redshift_default    ← Airflow connection (auto-resolved)
│   JSON: { conn_type, host, schema, login, port, extra }
│   Resolved by MWAA Secrets Manager backend
│
└── airflow/variables/account_a_raw_bucket  ← Airflow variable (auto-resolved)
    String: "enterprise-datalake-raw-<acct>-<region>"
    Resolved by MWAA Secrets Manager backend
```

### MWAA Secrets Backend Configuration

MWAA is configured with the AWS Secrets Manager backend in `airflow.cfg`:

```ini
[secrets]
backend = aws_airflow_community_providers.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
backend_kwargs = {
  "connections_prefix": "airflow/connections",
  "variables_prefix": "airflow/variables",
  "sep": "/"
}
```

With this configuration:
- `Variable.get("account_a_raw_bucket")` resolves `airflow/variables/account_a_raw_bucket` from Secrets Manager
- `conn_id="redshift_default"` resolves `airflow/connections/redshift_default` from Secrets Manager
- No passwords or hostnames appear anywhere in DAG code

### Secret Rotation Flow

```
Day 0:   Secret created with initial password
Day 30:  EventBridge triggers rotation Lambda
         Lambda: (1) creates new password in Redshift
                 (2) updates secret with new password
                 (3) verifies connection with new password
                 (4) deletes old password from Redshift
         All MWAA and application code reads the new secret transparently
```

---

## 6. Network Security

### Private-Only Access

- MWAA webserver is configured with `WebserverAccessMode: PRIVATE_ONLY`
- Redshift Serverless is `PubliclyAccessible: false`
- No resources have public IP addresses
- All internet access flows through NAT Gateways in public subnets (outbound only)

### S3 Bucket Policies — Defence in Depth

Each S3 bucket has a bucket policy as a second layer of defence beyond IAM:

```
Layer 1: IAM — role must have s3:GetObject permission
Layer 2: Bucket Policy — principal must be in the explicit AllowList
Layer 3: Lake Formation — principal must have LF TBAC grant on the table
Layer 4: KMS — principal's role must have kms:Decrypt on the CMK
```

All four layers must simultaneously permit access. A failure at any layer results in an `AccessDenied` error.

### VPC Flow Logs

All VPC traffic in Account B is captured in VPC Flow Logs to CloudWatch Logs, enabling:
- Detection of unexpected cross-subnet communication
- Forensic analysis after a security incident
- Compliance evidence for regulatory audits

---

## 7. Compliance Considerations

| Control | Implementation |
|---|---|
| Data minimisation | Lake Formation column-level grants prevent ETL jobs from reading PII columns they don't need |
| Access logging | S3 Server Access Logs enabled on all buckets (written to dedicated logs bucket) |
| Immutable audit trail | CloudTrail (recommended to enable org-level trail) captures all API calls across both accounts |
| Least privilege | Every IAM role scoped to minimum required actions and specific resource ARNs |
| Credential rotation | 30-day automatic rotation for all Redshift credentials |
| Encryption at rest | All S3 buckets and Secrets Manager secrets encrypted with KMS CMK |
| Encryption in transit | TLS enforced via S3 bucket policy Deny condition |
| Data residency | All resources deploy to a single configured AWS region |
