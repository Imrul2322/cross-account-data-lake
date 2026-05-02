"""
Glue Crawler Setup Script — Account B

Creates and configures all Glue Crawlers required by the data lake pipeline.
Run once after deploying the Account B IAM and Account A Lake Formation stacks.

Crawlers created:
  1. datalake-raw-crawler      — scans Account A raw S3 bucket; updates datalake_raw catalog
  2. datalake-staging-crawler  — scans Account A staging S3 bucket; updates datalake_staging catalog
  3. datalake-analytics-crawler — scans Account A analytics UNLOAD output; updates datalake_analytics

All crawlers run as GlueExecutionRole-AccountB which assumes CrossAccountGlueRole-AccountA
at crawl time for S3 access. Lake Formation TBAC governs which columns are exposed.

Usage:
    python setup_crawlers.py \
        --account-a-id 111111111111 \
        --account-b-id 222222222222 \
        --region us-east-1 \
        --environment prod \
        [--dry-run]
"""

import argparse
import json
import logging
import sys
import time

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Create Glue Crawlers for the data lake")
    p.add_argument("--account-a-id", required=True)
    p.add_argument("--account-b-id", required=True)
    p.add_argument("--region",       default="us-east-1")
    p.add_argument("--environment",  default="prod")
    p.add_argument("--dry-run",      action="store_true")
    return p.parse_args()


def bucket_name(prefix: str, account_id: str, region: str) -> str:
    return f"{prefix}-{account_id}-{region}"


def upsert_crawler(
    glue_client,
    crawler_config: dict,
    dry_run: bool,
) -> None:
    """Create or update a Glue Crawler. Fully idempotent."""
    name = crawler_config["Name"]
    try:
        existing = glue_client.get_crawler(Name=name)
        log.info("Crawler exists — updating: %s", name)
        if not dry_run:
            # Cannot update a running crawler
            state = existing["Crawler"]["State"]
            if state == "RUNNING":
                log.warning("Crawler %s is RUNNING — skipping update", name)
                return
            glue_client.update_crawler(**crawler_config)
            log.info("Updated crawler: %s", name)
        else:
            log.info("[DRY RUN] Would update: %s", name)
    except glue_client.exceptions.EntityNotFoundException:
        log.info("Creating new crawler: %s", name)
        if not dry_run:
            glue_client.create_crawler(**crawler_config)
            log.info("Created crawler: %s", name)
        else:
            log.info("[DRY RUN] Would create: %s", name)


def run_crawler_and_wait(
    glue_client,
    crawler_name: str,
    timeout_seconds: int = 900,
    dry_run: bool = False,
) -> None:
    """Start a crawler and block until it finishes."""
    if dry_run:
        log.info("[DRY RUN] Would start crawler: %s", crawler_name)
        return

    log.info("Starting crawler: %s", crawler_name)
    try:
        glue_client.start_crawler(Name=crawler_name)
    except glue_client.exceptions.CrawlerRunningException:
        log.warning("Crawler %s is already running", crawler_name)

    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        resp  = glue_client.get_crawler(Name=crawler_name)
        state = resp["Crawler"]["State"]
        log.info("  %s state: %s", crawler_name, state)

        if state == "READY":
            last_crawl = resp["Crawler"].get("LastCrawl", {})
            status = last_crawl.get("Status", "UNKNOWN")
            log.info("Crawler %s finished with status: %s", crawler_name, status)
            if status == "FAILED":
                raise RuntimeError(
                    f"Crawler {crawler_name} failed: {last_crawl.get('ErrorMessage')}"
                )
            return
        time.sleep(30)

    raise TimeoutError(f"Crawler {crawler_name} did not complete within {timeout_seconds}s")


def main() -> None:
    args = parse_args()
    glue = boto3.client("glue", region_name=args.region)
    sts  = boto3.client("sts",  region_name=args.region)

    caller = sts.get_caller_identity()
    log.info("Caller: %s (Account B: %s)", caller["Arn"], args.account_b_id)

    raw_bucket       = bucket_name("enterprise-datalake-raw",       args.account_a_id, args.region)
    staging_bucket   = bucket_name("enterprise-datalake-staging",    args.account_a_id, args.region)
    analytics_bucket = bucket_name("enterprise-datalake-analytics",  args.account_a_id, args.region)
    glue_role_arn    = f"arn:aws:iam::{args.account_b_id}:role/GlueExecutionRole-AccountB"

    # ── Common crawler settings ────────────────────────────────────────────────
    common_schema_change_policy = {
        "UpdateBehavior": "UPDATE_IN_DATABASE",
        "DeleteBehavior": "DEPRECATE_IN_DATABASE",
    }
    common_recrawl_policy = {
        "RecrawlBehavior": "CRAWL_NEW_FOLDERS_ONLY",
    }
    common_lineage_config = {
        "CrawlerLineageSettings": "DISABLE",
    }

    # ── Crawler Definitions ────────────────────────────────────────────────────

    crawlers = [
        # ── 1. Raw Data Crawler ────────────────────────────────────────────────
        {
            "Name":        f"datalake-raw-crawler-{args.environment}",
            "Role":        glue_role_arn,
            "DatabaseName": "datalake_raw",
            "Description": (
                "Crawls Account A raw S3 bucket. Discovers new partitions and "
                "schema changes from upstream data producers. Runs before each "
                "Glue ETL job to ensure the Data Catalog is up to date."
            ),
            "Targets": {
                "S3Targets": [
                    {
                        "Path": f"s3://{raw_bucket}/raw/",
                        # Exclude staging control files from schema inference
                        "Exclusions": [
                            "**/_SUCCESS",
                            "**/_metadata",
                            "**/_committed*",
                            "**/_started*",
                            "**/quarantine/**",
                        ],
                        # Cross-account S3 access via role chain
                        "ConnectionName": None,
                        "SampleSize": 10,
                    }
                ]
            },
            "SchemaChangePolicy": common_schema_change_policy,
            "RecrawlPolicy":      common_recrawl_policy,
            "LineageConfiguration": common_lineage_config,
            "Configuration": json.dumps({
                "Version": 1.0,
                "CrawlerOutput": {
                    "Partitions": {"AddOrUpdateBehavior": "InheritFromTable"},
                    "Tables":     {"AddOrUpdateBehavior": "MergeNewColumns"},
                },
                "Grouping": {
                    # Group files into logical tables by their S3 prefix depth
                    "TableGroupingPolicy":         "CombineCompatibleSchemas",
                    "TableLevelConfiguration":      3,    # s3://bucket/raw/{table}/
                },
            }),
            "Tags": {
                "Environment": args.environment,
                "DataQuality": "Raw",
                "ManagedBy":   "setup_crawlers.py",
            },
        },

        # ── 2. Staging Data Crawler ────────────────────────────────────────────
        {
            "Name":        f"datalake-staging-crawler-{args.environment}",
            "Role":        glue_role_arn,
            "DatabaseName": "datalake_staging",
            "Description": (
                "Crawls Account A staging S3 bucket. Registers cleaned and "
                "validated partitions so Redshift external schemas and Athena "
                "can query them without waiting for the main crawler."
            ),
            "Targets": {
                "S3Targets": [
                    {
                        "Path":       f"s3://{staging_bucket}/staging/",
                        "Exclusions": ["**/quarantine/**", "**/_SUCCESS"],
                        "SampleSize": 5,
                    }
                ]
            },
            "SchemaChangePolicy": common_schema_change_policy,
            "RecrawlPolicy":      common_recrawl_policy,
            "LineageConfiguration": common_lineage_config,
            "Configuration": json.dumps({
                "Version": 1.0,
                "CrawlerOutput": {
                    "Partitions": {"AddOrUpdateBehavior": "InheritFromTable"},
                    "Tables":     {"AddOrUpdateBehavior": "MergeNewColumns"},
                },
                "Grouping": {
                    "TableGroupingPolicy":    "CombineCompatibleSchemas",
                    "TableLevelConfiguration": 3,
                },
            }),
            "Tags": {
                "Environment": args.environment,
                "DataQuality": "Validated",
                "ManagedBy":   "setup_crawlers.py",
            },
        },

        # ── 3. Analytics / UNLOAD Crawler ─────────────────────────────────────
        {
            "Name":        f"datalake-analytics-crawler-{args.environment}",
            "Role":        glue_role_arn,
            "DatabaseName": "datalake_analytics",
            "Description": (
                "Crawls Account A analytics bucket for Redshift UNLOAD output. "
                "Enables Athena and QuickSight to query certified reports directly "
                "without going through Redshift."
            ),
            "Targets": {
                "S3Targets": [
                    {
                        "Path":       f"s3://{analytics_bucket}/unload/",
                        "Exclusions": ["**/_metadata"],
                        "SampleSize": 3,
                    }
                ]
            },
            "SchemaChangePolicy": {
                "UpdateBehavior": "UPDATE_IN_DATABASE",
                "DeleteBehavior": "LOG",   # Log rather than deprecate — analytics tables are stable
            },
            "RecrawlPolicy": {
                "RecrawlBehavior": "CRAWL_NEW_FOLDERS_ONLY",
            },
            "LineageConfiguration": common_lineage_config,
            "Configuration": json.dumps({
                "Version": 1.0,
                "CrawlerOutput": {
                    "Partitions": {"AddOrUpdateBehavior": "InheritFromTable"},
                    "Tables":     {"AddOrUpdateBehavior": "MergeNewColumns"},
                },
                "Grouping": {
                    "TableGroupingPolicy":    "CombineCompatibleSchemas",
                    "TableLevelConfiguration": 3,
                },
            }),
            "Tags": {
                "Environment": args.environment,
                "DataQuality": "Certified",
                "ManagedBy":   "setup_crawlers.py",
            },
        },
    ]

    # ── Create / Update All Crawlers ──────────────────────────────────────────
    for crawler_config in crawlers:
        upsert_crawler(glue, crawler_config, args.dry_run)

    log.info("All crawlers configured.")

    # ── Optional: run raw crawler immediately to bootstrap the catalog ────────
    if not args.dry_run:
        log.info("Running raw crawler to bootstrap Data Catalog partitions...")
        run_crawler_and_wait(
            glue,
            crawler_name=f"datalake-raw-crawler-{args.environment}",
            timeout_seconds=900,
        )
        log.info("Data Catalog bootstrapped. Pipeline is ready.")
    else:
        log.info("[DRY RUN] Skipping crawler run.")


if __name__ == "__main__":
    main()
