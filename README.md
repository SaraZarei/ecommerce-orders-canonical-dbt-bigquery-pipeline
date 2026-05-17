# Ecommerce Orders Pipeline
### Amazon + Shopify → BigQuery Canonical Model + KPI Marts

A production-grade **end-to-end data engineering pipeline** that ingests order data from two ecommerce sources (Amazon Seller Central, Shopify), unifies them into a canonical model, and builds analytics-ready KPI marts in BigQuery — all orchestrated with Apache Airflow and transformed with dbt.

---

## Architecture Overview

```
┌─────────────────┐     ┌───────────────────┐
│  Amazon S3      │     │  Shopify REST API  │
│  (TSV reports)  │     │  (JSON orders)     │
└────────┬────────┘     └────────┬──────────┘
         │  Python ingestion      │
         ▼                        ▼
┌────────────────────────────────────────────┐
│            BigQuery — Raw Layer            │
│  very_raw_amazon_orders                    │
│  very_raw_shopify_orders                   │
└────────────────────┬───────────────────────┘
                     │  dbt — Staging
                     ▼
┌────────────────────────────────────────────┐
│          BigQuery — Staging Layer          │
│  stg_amazon_orders   (clean + DQ flags)   │
│  stg_shopify_orders  (clean + DQ flags)   │
└────────────────────┬───────────────────────┘
                     │  dbt — Intermediate
                     ▼
┌────────────────────────────────────────────┐
│       BigQuery — Intermediate Layer        │
│  int_amazon_shopify_orders  (UNION ALL)    │
│  int_orders_canonical       (dedupe +      │
│                              business      │
│                              rules)        │
└────────────────────┬───────────────────────┘
                     │  dbt — Marts
                     ▼
┌────────────────────────────────────────────┐
│          BigQuery — Mart Layer             │
│  mart_fact_orders                          │
│  mart_dim_customers                        │
│  mart_kpi_orders_daily_currency            │
│  mart_kpi_orders_country_daily_currency    │
│  mart_kpi_orders_status_daily              │
│  mart_kpi_freshness_lag                    │
└────────────────────────────────────────────┘
         │  Airflow DAG orchestrates all of the above
         │  GitHub Actions CI runs dbt compile + lint
```

---

## Project Roadmap / Layer Diagram

```mermaid
flowchart TD
    A["Raw Data Landing\nvery_raw_amazon_orders\nvery_raw_shopify_orders"] --> B

    B["Staging Layer\nstg_amazon_orders\nstg_shopify_orders\n(cleaned + DQ flags)"] --> C

    C["Integration Layer\nint_amazon_shopify_orders\n(UNION ALL — unified schema)"] --> D

    D["Canonical Layer\nint_orders_canonical\n(dedupe · keys · statuses · money · flags)"] --> E

    E["Fact Table\nmart_fact_orders\n(revenue rule applied)"] --> F
    E --> G
    E --> H
    E --> I
    E --> J
    E --> K

    F["mart_kpi_orders_daily_currency\nGrain: date × source × currency"]
    G["mart_kpi_orders_country_daily_currency\nGrain: date × source × country × currency"]
    H["mart_kpi_orders_status_daily\nGrain: date × source × status"]
    I["mart_kpi_freshness_lag\nGrain: ingest_date × source"]
    J["mart_dim_customers\nGrain: customer × source"]
    K["Future: FX conversion · RFM · cohorts"]
```

---

## Repository Structure

```
ecommerce-orders-pipeline/
│
├── dbt/                                    # dbt project
│   ├── dbt_project.yml                     # project config + variable defaults
│   ├── packages.yml                        # dbt-utils, dbt-expectations
│   ├── profiles.yml                        # BigQuery connection profiles (template)
│   └── models/
│       ├── sources.yml                     # raw source definitions + freshness checks
│       ├── staging/
│       │   ├── amazon/
│       │   │   ├── stg_amazon_orders.sql
│       │   │   └── _stg_amazon__models.yml
│       │   └── shopify/
│       │       ├── stg_shopify_orders.sql
│       │       └── _stg_shopify__models.yml
│       ├── intermediate/
│       │   ├── int_amazon_shopify_orders.sql
│       │   ├── int_orders_canonical.sql
│       │   └── _int__models.yml
│       └── marts/
│           ├── core/
│           │   ├── mart_fact_orders.sql
│           │   ├── mart_dim_customers.sql
│           │   └── _core__models.yml
│           └── kpi/
│               ├── mart_kpi_orders_daily_currency.sql
│               ├── mart_kpi_orders_country_daily_currency.sql
│               ├── mart_kpi_orders_status_daily.sql
│               ├── mart_kpi_freshness_lag.sql
│               └── _kpi__models.yml
│
├── ingestion/                              # Python ingestion scripts
│   ├── load_amazon_orders.py               # S3 TSV → BigQuery raw
│   ├── load_shopify_orders.py              # Shopify REST API → BigQuery raw
│   └── utils.py                            # shared BQ client, logging helpers
│
├── orchestration/
│   └── dags/
│       └── ecommerce_pipeline_dag.py       # Airflow DAG (ingest → dbt → SLA check)
│
├── scripts/
│   └── generate_sample_data.py             # generates reproducible sample TSV + JSON
│
├── sample_data/                            # pre-generated sample output CSVs
│   ├── mart_fact_orders.csv
│   ├── mart_dim_customers.csv
│   ├── mart_kpi_orders_daily_currency.csv
│   ├── mart_kpi_orders_country_daily_currency.csv
│   ├── mart_kpi_orders_status_daily.csv
│   ├── mart_kpi_freshness_lag.csv
│   └── int_orders_canonical.csv
│
├── .github/workflows/dbt_ci.yml           # CI: lint + dbt compile + docs
├── docker-compose.yml                      # local Airflow dev environment
├── requirements.txt
└── .gitignore
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Cloud Warehouse | **BigQuery** (partitioned + clustered tables) |
| Transformation | **dbt** (BigQuery adapter, dbt-utils, dbt-expectations) |
| Ingestion | **Python** (boto3 for S3, requests for Shopify REST API) |
| Orchestration | **Apache Airflow** 2.9 (LocalExecutor, Python + Bash Operators) |
| CI/CD | **GitHub Actions** (lint, dbt compile, docs artifact) |
| Local Dev | **Docker Compose** (Airflow + PostgreSQL metadata DB) |
| Data Quality | **dbt tests** (not_null, unique, accepted_values) + **DQ flag columns** |

---

## Getting Started

### Prerequisites

- Python 3.11+
- GCP project with BigQuery enabled
- (For ingestion) AWS credentials with S3 read access
- (For ingestion) Shopify private app access token

### 1. Clone and install

```bash
git clone https://github.com/<your-username>/ecommerce-orders-pipeline.git
cd ecommerce-orders-pipeline

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure dbt

Copy the profiles template to your dbt home directory and fill in your GCP project:

```bash
cp dbt/profiles.yml ~/.dbt/profiles.yml
# Edit ~/.dbt/profiles.yml — set project, dataset, location
```

### 3. Install dbt packages

```bash
cd dbt
dbt deps
```

### 4. Run dbt

```bash
# Compile only (no BigQuery connection needed)
dbt parse

# Run all models
dbt run

# Run specific layer
dbt run --select staging
dbt run --select intermediate
dbt run --select marts

# Run tests
dbt test

# Generate docs
dbt docs generate && dbt docs serve
```

### 5. Local Airflow (Docker)

```bash
# First time only
echo "AIRFLOW_UID=$(id -u)" >> .env

# Fill in your secrets
cp .env.example .env   # edit GCP_PROJECT, SHOPIFY_*, S3_BUCKET, etc.

docker compose up airflow-init
docker compose up -d

# Open http://localhost:8080  (admin / admin)
```

### 6. Generate sample data

```bash
python scripts/generate_sample_data.py --rows 50 --seed 42
# Writes to sample_data/amazon_orders_sample.tsv
#          sample_data/shopify_orders_sample.json
```

---

## Data Pipeline Details

### Ingestion

| Script | Source | Target raw table | Method |
|---|---|---|---|
| `load_amazon_orders.py` | S3 TSV reports | `very_raw_amazon_orders` | boto3 paginator → pandas → BQ load job |
| `load_shopify_orders.py` | Shopify REST API | `very_raw_shopify_orders` | cursor-based pagination, 1000-row batches |

Both scripts support:
- `--dry-run` mode (no BQ writes)
- CLI flags **and** environment variable configuration
- Automatic UTC timestamp (`ingested_at`) added to every row

### dbt Model Layers

#### Staging
Each source gets its own staging model that:
- Cleans fields (`TRIM`, empty → `NULL`, `UPPER`)
- Casts types (`FLOAT → NUMERIC` for money)
- Derives dates (`order_date`, `ingest_date`)
- Adds **~15–20 DQ flag columns** (`dq_*`) for each critical field
- Normalises enums to canonical values (order_status, fulfillment_channel)

#### Intermediate
- `int_amazon_shopify_orders`: `UNION ALL` with shared column names
- `int_orders_canonical`: deduplication (latest row per order), global customer key, status standardisation, money rounding, geo canonicalisation, business flags, DQ rollup flag

#### Marts
| Table | Grain | Purpose |
|---|---|---|
| `mart_fact_orders` | order | Order-level fact; adds revenue rule (`is_revenue_eligible`, `revenue_amount`) |
| `mart_dim_customers` | customer × source | Lifetime LTV, first/last order, primary currency, multi-currency flag |
| `mart_kpi_orders_daily_currency` | date × source × currency | Daily revenue, AOV, cancellation rate |
| `mart_kpi_orders_country_daily_currency` | date × source × country × currency | Geo revenue breakdown |
| `mart_kpi_orders_status_daily` | date × source × status | Operational order funnel monitoring |
| `mart_kpi_freshness_lag` | ingest_date × source | Pipeline SLA / latency monitoring |

### Revenue Rule

An order contributes to `revenue_amount` only if:
- `is_test_order = false`
- `is_cancelled = false`
- `is_refund_or_return = false`
- `order_total_num IS NOT NULL AND >= 0`

All KPI marts use `SUM(revenue_amount)` and `COUNTIF(is_revenue_eligible)` — consistent everywhere.

### Airflow DAG

```
ingest_amazon ──┐
                ├── dbt_staging ── dbt_intermediate ── dbt_marts ── dbt_test ── freshness_sla_check
ingest_shopify ──┘
```

- Schedule: daily at `06:00 UTC`
- Ingestion tasks run in **parallel**
- dbt layers run **sequentially** (staging → intermediate → marts)
- Freshness SLA check queries `mart_kpi_freshness_lag` and fails the DAG if `max_lag_days > 3`

---

## BigQuery Optimisations

All tables use:
- **Partitioning** — reduces query cost by scanning only relevant date ranges
- **Clustering** — speeds up filtering and joining on common dimensions

| Table | Partition | Cluster |
|---|---|---|
| `stg_amazon_orders` | `ingest_date` | `amazon_order_id` |
| `stg_shopify_orders` | `order_date` | `id` |
| `int_amazon_shopify_orders` | `order_date` | `source_system, order_id` |
| `int_orders_canonical` | `order_date` | `source_system, order_id` |
| `mart_fact_orders` | `order_date` | `source_system, global_customer_id` |
| `mart_kpi_*_daily*` | `order_date` | varies per mart |
| `mart_kpi_freshness_lag` | `ingest_date` | `source_system` |

---

## Data Quality

**Flag columns** (stored in every staging + canonical + fact row):

- `dq_*_is_null` — critical field is missing
- `dq_*_is_negative` — numeric value is unexpectedly negative
- `dq_*_invalid_format` — currency/country code fails regex validation
- `dq_*_is_future` / `dq_*_is_too_old` — date out of valid range
- `dq_has_issue` — rollup: `true` if any critical DQ flag is `true`

**dbt tests** (in schema YAMLs):

- `not_null` on all key + critical metric columns
- `unique` on `global_order_id` in canonical + fact tables
- `accepted_values` on `source_system`, `order_status_canon`, `fulfillment_channel_cleaned`

---

## CI/CD

GitHub Actions (`.github/workflows/dbt_ci.yml`) runs on every push to `main`/`develop` and all PRs:

1. **Python lint** — `ruff` + `black --check`
2. **dbt compile** — `dbt parse` validates all SQL syntax and YAML without connecting to BigQuery
3. **dbt docs generate** — uploads docs as a build artifact (main branch only)

---

## Future Enhancements

- **FX currency conversion** — join a daily FX rates table to produce EUR-normalised revenue
- **RFM segmentation** — built on `mart_dim_customers` (recency, frequency, monetary)
- **Cohort analysis** — weekly/monthly retention using `first_order_date_revenue_eligible`
- **WooCommerce** — add a third source following the same staging → intermediate → canonical pattern
- **Incremental dbt models** — switch from full-refresh to incremental using `is_incremental()` macro
- **Great Expectations** — additional expectation suites on raw landing tables
- **Power BI / Looker Studio** dashboard — connect to `mart_kpi_orders_daily_currency`

---

## Author

**Sara Zarei** — Data Analytics Engineer  
[LinkedIn](https://linkedin.com/in/sara-zarei) · Munich, Germany
