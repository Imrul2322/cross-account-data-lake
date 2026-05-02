"""
Account A — Lake Formation Bootstrap Script

Run this ONCE after deploying the Account A CloudFormation stacks.
It performs operations that CloudFormation cannot natively automate:
  1. Switch the data lake settings to Lake Formation mode (disable IAM-only)
  2. Register S3 locations with the LF service role
  3. Apply LF-Tags to Glue Catalog tables discovered by the crawler
  4. Grant cross-account principal permissions to Account B roles

Usage:
    python setup_lake_formation.py \
        --account-b-id 123456789012 \
        --s3-stack-name datalake-account-a-s3 \
        --iam-stack-name datalake-account-a-iam \
        --lf-stack-name datalake-account-a-lakeformation \
        --region us-east-1 \
        [--dry-run]
"""

import argparse
import json
import logging
import sys
from typing import Any

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)

# ── CLI Arguments ─────────────────────────────────────────────────────────────

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bootstrap Lake Formation in Account A")
    p.add_argument("--account-b-id",    required=True,  help="Account B AWS Account ID")
    p.add_argument("--s3-stack-name",   required=True,  help="CloudFormation stack name for S3 resources")
    p.add_argument("--iam-stack-name",  required=True,  help="CloudFormation stack name for IAM roles")
    p.add_argument("--lf-stack-name",   required=True,  help="CloudFormation stack name for Lake Formation")
    p.add_argument("--region",          default="us-east-1")
    p.add_argument("--dry-run",         action="store_true", help="Print actions without executing")
    return p.parse_args()

# ── CloudFormation Output Resolver ────────────────────────────────────────────

def get_cfn_outputs(cf_client, stack_name: str) -> dict[str, str]:
    resp = cf_client.describe_stacks(StackName=stack_name)
    outputs = resp["Stacks"][0].get("Outputs", [])
    return {o["OutputKey"]: o["OutputValue"] for o in outputs}

# ── Lake Formation Helpers ────────────────────────────────────────────────────

def set_lake_formation_mode(lf_client, admin_role_arn: str, lf_service_role_arn: str, dry_run: bool) -> None:
    """
    Configure Lake Formation as the authoritative permission system.
    After this call, IAM policies alone are insufficient for data access —
    LF permissions must also be granted.
    """
    log.info("Configuring Lake Formation data lake settings")
    settings = {
        "DataLakeAdmins": [
            {"DataLakePrincipalIdentifier": admin_role_arn},
            {"DataLakePrincipalIdentifier": lf_service_role_arn},
        ],
        "CreateDatabaseDefaultPermissions": [],   # Remove default IAM-based permissions
        "CreateTableDefaultPermissions": [],       # Remove default IAM-based permissions
    }

    if dry_run:
        log.info("[DRY RUN] Would put data lake settings: %s", json.dumps(settings, indent=2))
        return

    lf_client.put_data_lake_settings(DataLakeSettings=settings)
    log.info("Lake Formation settings applied — IAM-only mode disabled")

def register_s3_location(lf_client, bucket_arn: str, lf_role_arn: str, dry_run: bool) -> None:
    """
    Register an S3 path with Lake Formation. This transfers credential-vending
    authority from IAM to Lake Formation for all paths under this prefix.
    """
    log.info("Registering S3 location: %s", bucket_arn)
    if dry_run:
        log.info("[DRY RUN] Would register: %s with role: %s", bucket_arn, lf_role_arn)
        return

    try:
        lf_client.register_resource(
            ResourceArn=bucket_arn,
            UseServiceLinkedRole=False,
            RoleArn=lf_role_arn,
        )
        log.info("Registered: %s", bucket_arn)
    except lf_client.exceptions.AlreadyExistsException:
        log.info("Already registered (idempotent): %s", bucket_arn)

def create_lf_tags(lf_client, tags: dict[str, list[str]], dry_run: bool) -> None:
    """Create the LF-Tag ontology. Idempotent — updates if the tag key exists."""
    for key, values in tags.items():
        log.info("Creating LF-Tag: %s = %s", key, values)
        if dry_run:
            continue
        try:
            lf_client.create_lf_tag(TagKey=key, TagValues=values)
        except lf_client.exceptions.AlreadyExistsException:
            lf_client.update_lf_tag(
                TagKey=key,
                TagValuesToAdd=[v for v in values],
            )

def apply_database_tags(
    lf_client,
    catalog_id: str,
    database_name: str,
    tags: list[dict[str, Any]],
    dry_run: bool,
) -> None:
    log.info("Applying LF-Tags to database: %s → %s", database_name, tags)
    if dry_run:
        return

    lf_client.add_lf_tags_to_resource(
        CatalogId=catalog_id,
        Resource={"Database": {"CatalogId": catalog_id, "Name": database_name}},
        LFTags=tags,
    )

def grant_lf_tag_permissions(
    lf_client,
    principal_arn: str,
    catalog_id: str,
    resource_type: str,
    tag_expression: list[dict[str, Any]],
    permissions: list[str],
    dry_run: bool,
) -> None:
    log.info(
        "Granting %s on LFTagPolicy(%s, %s) to %s",
        permissions, resource_type, tag_expression, principal_arn,
    )
    if dry_run:
        return

    try:
        lf_client.grant_permissions(
            Principal={"DataLakePrincipalIdentifier": principal_arn},
            Resource={
                "LFTagPolicy": {
                    "CatalogId": catalog_id,
                    "ResourceType": resource_type,
                    "Expression": tag_expression,
                }
            },
            Permissions=permissions,
            PermissionsWithGrantOption=[],
        )
    except lf_client.exceptions.AlreadyExistsException:
        log.info("Permission grant already exists (idempotent)")

def grant_cross_account_database_access(
    lf_client,
    principal_arn: str,
    catalog_id: str,
    database_name: str,
    permissions: list[str],
    dry_run: bool,
) -> None:
    log.info("Granting %s on database %s to %s", permissions, database_name, principal_arn)
    if dry_run:
        return

    lf_client.grant_permissions(
        Principal={"DataLakePrincipalIdentifier": principal_arn},
        Resource={"Database": {"CatalogId": catalog_id, "Name": database_name}},
        Permissions=permissions,
        PermissionsWithGrantOption=[],
    )

# ── Main Bootstrap Sequence ───────────────────────────────────────────────────

def main() -> None:
    args = parse_args()

    session  = boto3.Session(region_name=args.region)
    cf       = session.client("cloudformation")
    lf       = session.client("lakeformation")
    sts      = session.client("sts")

    caller   = sts.get_caller_identity()
    account_a_id  = caller["Account"]
    admin_arn     = caller["Arn"]

    log.info("Running as: %s (Account A: %s)", admin_arn, account_a_id)
    log.info("Target Account B: %s", args.account_b_id)

    # ── Resolve CloudFormation Outputs ────────────────────────────────────────
    s3_outputs  = get_cfn_outputs(cf, args.s3_stack_name)
    iam_outputs = get_cfn_outputs(cf, args.iam_stack_name)
    lf_outputs  = get_cfn_outputs(cf, args.lf_stack_name)

    raw_bucket_arn    = s3_outputs["RawDataBucketArn"]
    lf_service_role   = s3_outputs["LakeFormationRoleArn"]
    glue_role_arn     = iam_outputs["CrossAccountGlueRoleArn"]
    mwaa_role_arn     = iam_outputs["CrossAccountMWAARoleArn"]
    redshift_role_arn = iam_outputs["CrossAccountRedshiftRoleArn"]

    log.info("S3 outputs resolved: raw_bucket_arn=%s", raw_bucket_arn)

    # ── Step 1: Configure Lake Formation Mode ─────────────────────────────────
    set_lake_formation_mode(
        lf_client=lf,
        admin_role_arn=admin_arn,
        lf_service_role_arn=lf_service_role,
        dry_run=args.dry_run,
    )

    # ── Step 2: Register S3 Locations ─────────────────────────────────────────
    for bucket_arn in [raw_bucket_arn]:
        register_s3_location(lf, bucket_arn, lf_service_role, args.dry_run)

    # ── Step 3: Create LF-Tag Ontology ────────────────────────────────────────
    lf_tag_ontology = {
        "Confidential":    ["True", "False"],
        "Department":      ["Marketing", "Finance", "Engineering", "HR", "Operations", "Analytics"],
        "DataQuality":     ["Raw", "Validated", "Curated", "Certified"],
        "RetentionPolicy": ["Short", "Standard", "Long", "Indefinite"],
    }
    create_lf_tags(lf, lf_tag_ontology, args.dry_run)

    # ── Step 4: Tag Databases ─────────────────────────────────────────────────
    database_tag_map = {
        "datalake_raw": [
            {"TagKey": "Confidential",    "TagValues": ["True"]},
            {"TagKey": "DataQuality",     "TagValues": ["Raw"]},
            {"TagKey": "RetentionPolicy", "TagValues": ["Long"]},
        ],
        "datalake_staging": [
            {"TagKey": "DataQuality",     "TagValues": ["Validated"]},
            {"TagKey": "RetentionPolicy", "TagValues": ["Short"]},
        ],
        "datalake_analytics": [
            {"TagKey": "DataQuality",     "TagValues": ["Certified"]},
            {"TagKey": "Confidential",    "TagValues": ["False"]},
        ],
    }

    for db_name, tags in database_tag_map.items():
        apply_database_tags(lf, account_a_id, db_name, tags, args.dry_run)

    # ── Step 5: Grant TBAC Permissions to Account B Roles ────────────────────
    # Glue role: read Raw + Validated (non-confidential only)
    grant_lf_tag_permissions(
        lf_client=lf,
        principal_arn=glue_role_arn,
        catalog_id=account_a_id,
        resource_type="TABLE",
        tag_expression=[
            {"TagKey": "DataQuality",  "TagValues": ["Raw", "Validated"]},
            {"TagKey": "Confidential", "TagValues": ["False"]},
        ],
        permissions=["SELECT", "DESCRIBE"],
        dry_run=args.dry_run,
    )

    # Glue role: write/create tables in Staging database
    grant_cross_account_database_access(
        lf_client=lf,
        principal_arn=glue_role_arn,
        catalog_id=account_a_id,
        database_name="datalake_staging",
        permissions=["CREATE_TABLE", "ALTER", "DROP", "DESCRIBE"],
        dry_run=args.dry_run,
    )

    # MWAA role: describe all tiers (for S3 sensor and catalog polling)
    grant_lf_tag_permissions(
        lf_client=lf,
        principal_arn=mwaa_role_arn,
        catalog_id=account_a_id,
        resource_type="TABLE",
        tag_expression=[
            {"TagKey": "DataQuality", "TagValues": ["Raw", "Validated", "Certified"]},
        ],
        permissions=["DESCRIBE"],
        dry_run=args.dry_run,
    )

    # Redshift role: read/write Analytics (Certified) tables
    grant_lf_tag_permissions(
        lf_client=lf,
        principal_arn=redshift_role_arn,
        catalog_id=account_a_id,
        resource_type="TABLE",
        tag_expression=[
            {"TagKey": "DataQuality", "TagValues": ["Certified"]},
        ],
        permissions=["SELECT", "INSERT", "DESCRIBE"],
        dry_run=args.dry_run,
    )

    log.info(
        "%sLake Formation bootstrap complete.",
        "[DRY RUN] " if args.dry_run else "",
    )

if __name__ == "__main__":
    main()
