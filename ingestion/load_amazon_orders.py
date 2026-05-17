"""
ingestion/load_amazon_orders.py
────────────────────────────────
Ingests Amazon Seller Central order report files (TSV) from S3 into the
BigQuery raw landing table: very_raw_amazon_orders.

Usage
-----
    python -m ingestion.load_amazon_orders \\
        --bucket   my-s3-bucket \\
        --prefix   amazon/reports/orders/ \\
        --project  analytics_500550161 \\
        --dataset  analytics_500550161 \\
        --date     2025-12-29          # optional — defaults to today

Environment variables (alternative to CLI flags)
-------------------------------------------------
    GCP_PROJECT   — GCP project ID
    BQ_DATASET    — BigQuery dataset
    S3_BUCKET     — S3 bucket name
    S3_PREFIX     — S3 key prefix for report files
    AWS_REGION    — AWS region (default: eu-west-1)
"""

from __future__ import annotations

import argparse
import io
import logging
from datetime import date, datetime, timezone
from typing import Iterator

import boto3
import pandas as pd
from google.cloud import bigquery

from ingestion.utils import (
    configure_logging,
    env,
    get_bq_client,
    load_dataframe_to_bq,
    require_env,
    utcnow,
)

logger = logging.getLogger(__name__)

# ─── Constants ────────────────────────────────────────────────────────────────

RAW_TABLE = "very_raw_amazon_orders"

# Expected TSV columns from Amazon Seller Central order report
AMAZON_COLUMNS = [
    "amazon-order-id",
    "purchase-date",
    "last-updated-date",
    "order-status",
    "fulfillment-channel",
    "order-total",
    "currency",
    "ship-country",
    "buyer-id",
]

# Rename Amazon TSV headers → BigQuery column names
COLUMN_MAP = {
    "amazon-order-id":    "amazon_order_id",
    "purchase-date":      "purchase_date",
    "last-updated-date":  "last_updated_date",
    "order-status":       "order_status",
    "fulfillment-channel": "fulfillment_channel",
    "order-total":        "order_total",
    "currency":           "currency",
    "ship-country":       "ship_country",
    "buyer-id":           "buyer_id",
}

BQ_SCHEMA = [
    bigquery.SchemaField("ingested_at",        "TIMESTAMP"),
    bigquery.SchemaField("source_file",        "STRING"),
    bigquery.SchemaField("report_date",        "DATE"),
    bigquery.SchemaField("amazon_order_id",    "STRING"),
    bigquery.SchemaField("purchase_date",      "TIMESTAMP"),
    bigquery.SchemaField("last_updated_date",  "TIMESTAMP"),
    bigquery.SchemaField("order_status",       "STRING"),
    bigquery.SchemaField("fulfillment_channel","STRING"),
    bigquery.SchemaField("order_total",        "FLOAT64"),
    bigquery.SchemaField("currency",           "STRING"),
    bigquery.SchemaField("ship_country",       "STRING"),
    bigquery.SchemaField("buyer_id",           "STRING"),
]


# ─── S3 helpers ───────────────────────────────────────────────────────────────

def list_s3_keys(s3, bucket: str, prefix: str, report_date: date) -> list[str]:
    """List S3 object keys under prefix that contain the report_date string."""
    date_str = report_date.isoformat()          # e.g. "2025-12-29"
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if date_str in key and key.endswith((".tsv", ".txt", ".csv")):
                keys.append(key)
    logger.info("Found %d report file(s) for %s in s3://%s/%s", len(keys), date_str, bucket, prefix)
    return keys


def read_s3_tsv(s3, bucket: str, key: str) -> pd.DataFrame:
    """Download and parse a TSV file from S3 into a DataFrame."""
    obj = s3.get_object(Bucket=bucket, Key=key)
    body = obj["Body"].read().decode("utf-8")
    df = pd.read_csv(io.StringIO(body), sep="\t", dtype=str)
    # Normalise column names (lowercase, strip whitespace)
    df.columns = [c.strip().lower() for c in df.columns]
    return df


# ─── Transformation ───────────────────────────────────────────────────────────

def transform(df: pd.DataFrame, source_key: str, report_date: date) -> pd.DataFrame:
    """Rename columns, add pipeline metadata columns, cast types."""
    # Keep only known columns (tolerant of extra columns in export)
    available = [c for c in COLUMN_MAP if c in df.columns]
    df = df[available].rename(columns={c: COLUMN_MAP[c] for c in available})

    now_ts = utcnow()

    # Pipeline metadata
    df["ingested_at"] = now_ts
    df["source_file"] = source_key
    df["report_date"] = report_date

    # Type coercions (best-effort; staging SQL will validate further)
    for ts_col in ("purchase_date", "last_updated_date"):
        if ts_col in df.columns:
            df[ts_col] = pd.to_datetime(df[ts_col], errors="coerce", utc=True)

    if "order_total" in df.columns:
        df["order_total"] = pd.to_numeric(df["order_total"], errors="coerce")

    return df


# ─── Main ─────────────────────────────────────────────────────────────────────

def run(
    bucket: str,
    prefix: str,
    project: str,
    dataset: str,
    report_date: date,
    aws_region: str = "eu-west-1",
    dry_run: bool = False,
) -> int:
    """Full ingestion run. Returns total rows loaded."""
    s3 = boto3.client("s3", region_name=aws_region)
    bq = get_bq_client(project=project)
    table_id = f"{project}.{dataset}.{RAW_TABLE}"

    keys = list_s3_keys(s3, bucket, prefix, report_date)
    if not keys:
        logger.warning("No report files found for %s — nothing to load.", report_date)
        return 0

    total_rows = 0
    for key in keys:
        logger.info("Processing s3://%s/%s", bucket, key)
        raw_df = read_s3_tsv(s3, bucket, key)
        df = transform(raw_df, source_key=f"s3://{bucket}/{key}", report_date=report_date)

        logger.info("Transformed %d rows from %s", len(df), key)
        if dry_run:
            logger.info("[DRY RUN] Would load %d rows → %s", len(df), table_id)
        else:
            load_dataframe_to_bq(bq, df, table_id, schema=BQ_SCHEMA)
        total_rows += len(df)

    logger.info("Amazon ingestion complete — %d total rows loaded.", total_rows)
    return total_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load Amazon order reports from S3 → BigQuery")
    parser.add_argument("--bucket",    default=env("S3_BUCKET"),    help="S3 bucket name")
    parser.add_argument("--prefix",    default=env("S3_PREFIX", "amazon/reports/orders/"), help="S3 key prefix")
    parser.add_argument("--project",   default=env("GCP_PROJECT"),  help="GCP project ID")
    parser.add_argument("--dataset",   default=env("BQ_DATASET"),   help="BigQuery dataset")
    parser.add_argument("--region",    default=env("AWS_REGION", "eu-west-1"), help="AWS region")
    parser.add_argument("--date",      default=date.today().isoformat(), help="Report date (YYYY-MM-DD)")
    parser.add_argument("--dry-run",   action="store_true", help="Skip actual BigQuery load")
    return parser.parse_args()


if __name__ == "__main__":
    configure_logging()
    args = parse_args()
    run(
        bucket=args.bucket,
        prefix=args.prefix,
        project=args.project,
        dataset=args.dataset,
        report_date=date.fromisoformat(args.date),
        aws_region=args.region,
        dry_run=args.dry_run,
    )
