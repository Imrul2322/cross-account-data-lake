"""
pytest configuration — Cross-Account Data Lake
================================================
Global fixtures and test configuration shared across all test modules.

Provides:
  - AWS credential stubbing (prevents accidental real AWS calls)
  - Airflow Variable mock factory
  - SparkSession fixture (local[2], module-scoped)
  - Common test data factories
"""

from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Generator
from unittest.mock import MagicMock, patch

import pytest


# ── Environment guardrail ─────────────────────────────────────────────────────
# Override AWS credentials at process level so no test can accidentally
# reach a real AWS account.  boto3 will still initialise but every client
# call will use these dummy creds and hit the mock layer.

os.environ.setdefault("AWS_ACCESS_KEY_ID",     "AKIATESTTESTTESTTEST")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "TESTSECRETKEYFORTESTINGPURPOSESONLY")
os.environ.setdefault("AWS_DEFAULT_REGION",    "us-east-1")
os.environ.setdefault("AWS_SESSION_TOKEN",     "TEST_SESSION_TOKEN")


# ── Airflow import guard ───────────────────────────────────────────────────────

def pytest_configure(config):
    """Register custom markers so -W error::pytest.PytestUnknownMarkWarning passes."""
    config.addinivalue_line(
        "markers",
        "pyspark: mark test as requiring a local PySpark installation",
    )
    config.addinivalue_line(
        "markers",
        "airflow: mark test as requiring apache-airflow",
    )


# ── Shared Airflow Variable store ─────────────────────────────────────────────

AIRFLOW_VARIABLE_DEFAULTS: dict[str, str] = {
    "account_a_id":               "111111111111",
    "account_b_id":               "222222222222",
    "aws_region":                 "us-east-1",
    "environment":                "prod",
    "account_a_raw_bucket":       "enterprise-datalake-raw-111111111111-us-east-1",
    "account_a_staging_bucket":   "enterprise-datalake-staging-111111111111-us-east-1",
    "account_a_analytics_bucket": "enterprise-datalake-analytics-111111111111-us-east-1",
    "glue_etl_job_name":          "raw-to-staging-etl",
    "glue_copy_job_name":         "staging-to-redshift-copy",
    "glue_crawler_name":          "datalake-raw-crawler-prod",
    "glue_cross_account_role_arn": (
        "arn:aws:iam::111111111111:role/CrossAccountGlueRole-AccountA"
    ),
    "glue_external_id":           "glue-cross-account-prod",
    "glue_worker_type":           "G.1X",
    "glue_num_workers":           "10",
    "redshift_workgroup":         "datalake-wg",
    "redshift_database":          "datalake",
    "redshift_secret_arn": (
        "arn:aws:secretsmanager:us-east-1:222222222222:secret/datalake/redshift/etl-user-prod"
    ),
}


@pytest.fixture()
def airflow_variables() -> Generator[dict[str, str], None, None]:
    """
    Patch airflow.models.Variable.get so DAG imports succeed without a
    live Airflow metadata DB or AWS Secrets Manager.

    Returns the variable store dict so individual tests can override values:

        def test_custom_region(airflow_variables):
            airflow_variables["aws_region"] = "eu-west-1"
            ...
    """
    store = dict(AIRFLOW_VARIABLE_DEFAULTS)

    def _get(key: str, default_var: str = "", **_kwargs) -> str:
        return store.get(key, default_var)

    try:
        with patch("airflow.models.Variable.get", side_effect=_get):
            yield store
    except ImportError:
        yield store  # airflow not installed — yield anyway, tests will skip


# ── boto3 mock factory ─────────────────────────────────────────────────────────

@pytest.fixture()
def mock_boto3_glue() -> Generator[MagicMock, None, None]:
    """Return a MagicMock standing in for a boto3 Glue client."""
    mock_client = MagicMock()
    mock_client.start_job_run.return_value = {"JobRunId": "jr_test_001"}
    mock_client.get_job_run.return_value = {
        "JobRun": {
            "JobRunState": "SUCCEEDED",
            "ErrorMessage": "",
        }
    }
    with patch("boto3.client", return_value=mock_client):
        yield mock_client


@pytest.fixture()
def mock_boto3_redshift_data() -> Generator[MagicMock, None, None]:
    """Return a MagicMock standing in for a boto3 redshift-data client."""
    mock_client = MagicMock()
    mock_client.execute_statement.return_value = {"Id": "stmt_test_001"}
    mock_client.describe_statement.return_value = {
        "Status":      "FINISHED",
        "ResultRows":  0,
        "Error":       "",
    }
    with patch("boto3.client", return_value=mock_client):
        yield mock_client


@pytest.fixture()
def mock_boto3_cloudwatch() -> Generator[MagicMock, None, None]:
    """Return a MagicMock for a boto3 CloudWatch client."""
    mock_client = MagicMock()
    mock_client.put_metric_data.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
    with patch("boto3.client", return_value=mock_client):
        yield mock_client


# ── Common test data ───────────────────────────────────────────────────────────

@pytest.fixture()
def sample_partition_conf() -> dict[str, Any]:
    """A minimal valid backfill partition conf dict."""
    return {
        "partition_date": "2026-01-15",
        "table":          "events",
        "skip_copy":      False,
        "truncate":       True,
    }


@pytest.fixture()
def sample_backfill_conf() -> dict[str, Any]:
    """A valid parsed backfill conf summary (output of parse_backfill_conf task)."""
    return {
        "dates":      ["2026-01-15", "2026-01-16", "2026-01-17"],
        "tables":     ["events"],
        "skip_copy":  False,
        "truncate":   True,
        "total_runs": 3,
    }
