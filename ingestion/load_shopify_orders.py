"""
ingestion/load_shopify_orders.py
─────────────────────────────────
Ingests Shopify orders via the Shopify Admin REST API into the BigQuery
raw landing table: very_raw_shopify_orders.

Supports incremental loading: fetches only orders created/updated since
the last ingest date (configurable via --since or SHOPIFY_SINCE_DAYS env var).

Usage
-----
    python -m ingestion.load_shopify_orders \\
        --shop      my-store.myshopify.com \\
        --token     shpat_xxxxxxxxxxxx \\
        --project   analytics_500550161 \\
        --dataset   analytics_500550161 \\
        --since     2025-12-28          # optional — defaults to yesterday

Environment variables (alternative to CLI flags)
-------------------------------------------------
    GCP_PROJECT          — GCP project ID
    BQ_DATASET           — BigQuery dataset
    SHOPIFY_SHOP         — Shopify shop domain (xxx.myshopify.com)
    SHOPIFY_ACCESS_TOKEN — Private app / custom app access token
    SHOPIFY_SINCE_DAYS   — How many days back to look for orders (default: 1)
    SHOPIFY_API_VERSION  — API version to use (default: 2024-01)
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import date, datetime, timedelta, timezone
from typing import Iterator
from urllib.parse import urlencode

import pandas as pd
import requests
from google.cloud import bigquery

from ingestion.utils import (
    configure_logging,
    env,
    get_bq_client,
    load_dataframe_to_bq,
    utcnow,
)

logger = logging.getLogger(__name__)

RAW_TABLE        = "very_raw_shopify_orders"
API_VERSION      = "2024-01"
PAGE_SIZE        = 250          # max allowed by Shopify REST API
RATE_LIMIT_SLEEP = 0.5          # seconds between paginated requests

BQ_SCHEMA = [
    bigquery.SchemaField("id",                "STRING"),
    bigquery.SchemaField("customer_id",       "STRING"),
    bigquery.SchemaField("email",             "STRING"),
    bigquery.SchemaField("created_at",        "TIMESTAMP"),
    bigquery.SchemaField("processed_at",      "TIMESTAMP"),
    bigquery.SchemaField("financial_status",  "STRING"),
    bigquery.SchemaField("fulfillment_status","STRING"),
    bigquery.SchemaField("total_price",       "FLOAT64"),
    bigquery.SchemaField("subtotal_price",    "FLOAT64"),
    bigquery.SchemaField("total_discounts",   "FLOAT64"),
    bigquery.SchemaField("total_tax",         "FLOAT64"),
    bigquery.SchemaField("currency",          "STRING"),
    bigquery.SchemaField("shipping_country",  "STRING"),
    bigquery.SchemaField("test",              "BOOL"),
    bigquery.SchemaField("tags",              "STRING"),
    bigquery.SchemaField("ingested_at",       "TIMESTAMP"),
]


# ─── Shopify API client ───────────────────────────────────────────────────────

class ShopifyClient:
    """Minimal Shopify REST API client with cursor-based pagination."""

    def __init__(self, shop: str, token: str, api_version: str = API_VERSION):
        self.base_url = f"https://{shop}/admin/api/{api_version}"
        self.session = requests.Session()
        self.session.headers.update({"X-Shopify-Access-Token": token})

    def _get(self, path: str, params: dict) -> requests.Response:
        url = f"{self.base_url}{path}"
        response = self.session.get(url, params=params, timeout=30)
        response.raise_for_status()
        return response

    def orders(self, since_id: str | None = None, updated_at_min: str | None = None) -> Iterator[dict]:
        """Yield all orders using cursor-based pagination."""
        params: dict = {"limit": PAGE_SIZE, "status": "any"}
        if updated_at_min:
            params["updated_at_min"] = updated_at_min
        if since_id:
            params["since_id"] = since_id

        page_count = 0
        while True:
            resp = self._get("/orders.json", params)
            orders = resp.json().get("orders", [])
            yield from orders
            page_count += 1
            logger.debug("Fetched page %d (%d orders)", page_count, len(orders))

            # Cursor-based pagination via Link header
            link_header = resp.headers.get("Link", "")
            if 'rel="next"' not in link_header:
                break
            next_url = self._parse_next_link(link_header)
            params = self._extract_params(next_url)
            time.sleep(RATE_LIMIT_SLEEP)

    @staticmethod
    def _parse_next_link(link_header: str) -> str:
        for part in link_header.split(","):
            if 'rel="next"' in part:
                return part.split(";")[0].strip().strip("<>")
        return ""

    @staticmethod
    def _extract_params(url: str) -> dict:
        from urllib.parse import urlparse, parse_qs
        parsed = urlparse(url)
        return {k: v[0] for k, v in parse_qs(parsed.query).items()}


# ─── Transformation ───────────────────────────────────────────────────────────

def _safe_float(val) -> float | None:
    try:
        return float(val) if val is not None else None
    except (ValueError, TypeError):
        return None


def _shipping_country(order: dict) -> str | None:
    """Extract ISO-2 shipping country from the first shipping address."""
    addr = order.get("shipping_address") or {}
    return addr.get("country_code")


def transform_orders(orders: list[dict]) -> pd.DataFrame:
    """Flatten Shopify order JSON → flat DataFrame row."""
    now_ts = utcnow()
    rows = []
    for o in orders:
        rows.append({
            "id":                 str(o.get("id", "")),
            "customer_id":        str(o.get("customer", {}).get("id", "")) or None,
            "email":              o.get("email") or None,
            "created_at":         o.get("created_at"),
            "processed_at":       o.get("processed_at"),
            "financial_status":   o.get("financial_status"),
            "fulfillment_status": o.get("fulfillment_status"),
            "total_price":        _safe_float(o.get("total_price")),
            "subtotal_price":     _safe_float(o.get("subtotal_price")),
            "total_discounts":    _safe_float(o.get("total_discounts")),
            "total_tax":          _safe_float(o.get("total_tax_lines_sum") or o.get("total_tax")),
            "currency":           o.get("currency"),
            "shipping_country":   _shipping_country(o),
            "test":               bool(o.get("test", False)),
            "tags":               o.get("tags"),
            "ingested_at":        now_ts,
        })
    df = pd.DataFrame(rows)
    for ts_col in ("created_at", "processed_at"):
        df[ts_col] = pd.to_datetime(df[ts_col], errors="coerce", utc=True)
    return df


# ─── Main ─────────────────────────────────────────────────────────────────────

def run(
    shop: str,
    token: str,
    project: str,
    dataset: str,
    since_date: date,
    api_version: str = API_VERSION,
    dry_run: bool = False,
) -> int:
    """Full ingestion run. Returns total rows loaded."""
    client = ShopifyClient(shop=shop, token=token, api_version=api_version)
    bq = get_bq_client(project=project)
    table_id = f"{project}.{dataset}.{RAW_TABLE}"

    updated_at_min = datetime(
        since_date.year, since_date.month, since_date.day,
        tzinfo=timezone.utc
    ).isoformat()

    logger.info("Fetching Shopify orders updated since %s from %s", updated_at_min, shop)

    batch: list[dict] = []
    total_rows = 0
    BATCH_SIZE = 1000

    for order in client.orders(updated_at_min=updated_at_min):
        batch.append(order)
        if len(batch) >= BATCH_SIZE:
            df = transform_orders(batch)
            if dry_run:
                logger.info("[DRY RUN] Would load %d rows → %s", len(df), table_id)
            else:
                load_dataframe_to_bq(bq, df, table_id, schema=BQ_SCHEMA)
            total_rows += len(df)
            batch = []

    if batch:
        df = transform_orders(batch)
        if dry_run:
            logger.info("[DRY RUN] Would load %d rows → %s", len(df), table_id)
        else:
            load_dataframe_to_bq(bq, df, table_id, schema=BQ_SCHEMA)
        total_rows += len(df)

    logger.info("Shopify ingestion complete — %d total rows loaded.", total_rows)
    return total_rows


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load Shopify orders → BigQuery")
    parser.add_argument("--shop",       default=env("SHOPIFY_SHOP"),         help="Shopify shop domain")
    parser.add_argument("--token",      default=env("SHOPIFY_ACCESS_TOKEN"),  help="Shopify access token")
    parser.add_argument("--project",    default=env("GCP_PROJECT"),           help="GCP project ID")
    parser.add_argument("--dataset",    default=env("BQ_DATASET"),            help="BigQuery dataset")
    parser.add_argument("--api-version",default=env("SHOPIFY_API_VERSION", API_VERSION))
    parser.add_argument("--since",      default=None, help="Fetch orders updated since (YYYY-MM-DD)")
    parser.add_argument("--since-days", type=int, default=int(env("SHOPIFY_SINCE_DAYS", "1")),
                        help="Alternatively, fetch orders from N days ago")
    parser.add_argument("--dry-run",    action="store_true")
    return parser.parse_args()


if __name__ == "__main__":
    configure_logging()
    args = parse_args()

    if args.since:
        since = date.fromisoformat(args.since)
    else:
        since = date.today() - timedelta(days=args.since_days)

    run(
        shop=args.shop,
        token=args.token,
        project=args.project,
        dataset=args.dataset,
        since_date=since,
        api_version=args.api_version,
        dry_run=args.dry_run,
    )
