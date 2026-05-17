"""
scripts/generate_sample_data.py
────────────────────────────────
Generates realistic sample raw data files for local development and testing.

Outputs:
  sample_data/amazon_orders_sample.tsv   — mimics Amazon Seller Central report
  sample_data/shopify_orders_sample.json — mimics Shopify REST API response

Usage:
    python scripts/generate_sample_data.py
    python scripts/generate_sample_data.py --rows 50 --seed 99
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

# ─── Config ───────────────────────────────────────────────────────────────────

OUTPUT_DIR  = Path(__file__).parent.parent / "sample_data"
REPORT_DATE = date(2025, 12, 29)

CURRENCIES   = ["EUR", "USD", "GBP", "CHF", "SEK"]
EU_COUNTRIES = ["DE", "AT", "NL", "FR", "BE", "CH", "SE", "PL", "IT", "ES"]
AMAZON_STATUSES = ["Shipped", "Cancelled", "Pending", "Unshipped", "Completed", "Refunded"]
SHOPIFY_FINANCIAL = ["paid", "pending", "refunded", "partially_paid"]
SHOPIFY_FULFILLMENT = ["fulfilled", "unfulfilled", "partial", None]
CHANNELS = ["AFN", "MFN"]


def rand_dt(base: date, delta_days: int = 0) -> datetime:
    """Random datetime within a day."""
    d = base - timedelta(days=delta_days)
    h, m, s = random.randint(0, 23), random.randint(0, 59), random.randint(0, 59)
    return datetime(d.year, d.month, d.day, h, m, s, tzinfo=timezone.utc)


def rand_total(low: float = 5.0, high: float = 500.0, neg_prob: float = 0.03) -> float:
    """Random order total; occasionally negative (mimics refund edge cases)."""
    total = round(random.uniform(low, high), 2)
    if random.random() < neg_prob:
        total = -round(random.uniform(1, 20), 2)
    return total


# ─── Amazon ───────────────────────────────────────────────────────────────────

def generate_amazon_rows(n: int, report_date: date) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        purchase_date = rand_dt(report_date, delta_days=random.randint(0, 7))
        last_updated  = rand_dt(report_date, delta_days=random.randint(0, 2))
        status        = random.choice(AMAZON_STATUSES)
        currency      = random.choice(CURRENCIES)
        country       = random.choice(EU_COUNTRIES)
        channel       = random.choice(CHANNELS)
        total         = rand_total()
        ingested_at   = datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        # Occasionally introduce DQ issues
        if random.random() < 0.03:
            currency = "xx"          # invalid format
        if random.random() < 0.02:
            country  = "DEU"         # invalid format (3 chars)

        rows.append({
            "amazon-order-id":     f"A-{10000 + i:05d}",
            "purchase-date":       purchase_date.isoformat(),
            "last-updated-date":   last_updated.isoformat(),
            "order-status":        status,
            "fulfillment-channel": channel,
            "order-total":         "" if random.random() < 0.01 else str(total),
            "currency":            currency,
            "ship-country":        country,
            "buyer-id":            f"am_buyer_{random.randint(1, n // 3):04d}",
            # pipeline metadata columns added at ingest time:
            "_ingested_at":        ingested_at,
            "_source_file":        f"s3://my-amazon-reports/amazon/reports/orders/{report_date}.tsv",
            "_report_date":        report_date.isoformat(),
        })
    return rows


def write_amazon_tsv(rows: list[dict], path: Path) -> None:
    # Exclude pipeline metadata cols (they're added by the loader, not in raw TSV)
    cols = [c for c in rows[0] if not c.startswith("_")]
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=cols, delimiter="\t")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row[k] for k in cols})
    print(f"Written {len(rows)} Amazon rows → {path}")


# ─── Shopify ──────────────────────────────────────────────────────────────────

def generate_shopify_orders(n: int, report_date: date) -> list[dict]:
    orders = []
    for i in range(1, n + 1):
        created_at   = rand_dt(report_date, delta_days=random.randint(0, 7))
        processed_at = created_at + timedelta(minutes=random.randint(1, 30))
        fin_status   = random.choice(SHOPIFY_FINANCIAL)
        ful_status   = random.choice(SHOPIFY_FULFILLMENT)
        currency     = random.choice(CURRENCIES)
        country      = random.choice(EU_COUNTRIES)
        total        = rand_total()
        subtotal     = round(total * 0.85, 2) if total > 0 else 0
        discounts    = round(random.uniform(0, 10), 2)
        tax          = round(total * 0.15, 2) if total > 0 else 0
        is_test      = random.random() < 0.05

        customer_id = random.randint(10000, 10000 + n // 3)

        orders.append({
            "id":                 str(500000 + i),
            "customer": {"id": customer_id},
            "email":              f"user{customer_id}@example.com",
            "created_at":         created_at.isoformat(),
            "processed_at":       processed_at.isoformat(),
            "financial_status":   fin_status,
            "fulfillment_status": ful_status,
            "total_price":        str(total),
            "subtotal_price":     str(subtotal),
            "total_discounts":    str(discounts),
            "total_tax":          str(tax),
            "currency":           currency,
            "shipping_address":   {"country_code": country},
            "test":               is_test,
            "tags":               random.choice(["", "", "vip", "wholesale", "vip,repeat"]),
        })
    return orders


def write_shopify_json(orders: list[dict], path: Path) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"orders": orders}, f, indent=2, default=str)
    print(f"Written {len(orders)} Shopify orders → {path}")


# ─── Main ─────────────────────────────────────────────────────────────────────

def main(n_amazon: int, n_shopify: int, seed: int, report_date: date) -> None:
    random.seed(seed)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    amazon_rows = generate_amazon_rows(n_amazon, report_date)
    write_amazon_tsv(amazon_rows, OUTPUT_DIR / "amazon_orders_sample.tsv")

    shopify_orders = generate_shopify_orders(n_shopify, report_date)
    write_shopify_json(shopify_orders, OUTPUT_DIR / "shopify_orders_sample.json")

    print(f"\nSample data written to: {OUTPUT_DIR.resolve()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate sample ecommerce data")
    parser.add_argument("--rows",        type=int, default=30, help="Rows per source (default: 30)")
    parser.add_argument("--seed",        type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument("--report-date", default=REPORT_DATE.isoformat(), help="Report date YYYY-MM-DD")
    args = parser.parse_args()

    main(
        n_amazon=args.rows,
        n_shopify=args.rows,
        seed=args.seed,
        report_date=date.fromisoformat(args.report_date),
    )
