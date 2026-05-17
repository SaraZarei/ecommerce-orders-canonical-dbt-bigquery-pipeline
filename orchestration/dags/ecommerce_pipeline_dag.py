"""
orchestration/dags/ecommerce_pipeline_dag.py
─────────────────────────────────────────────
Airflow DAG: daily ecommerce orders pipeline

Schedule: every day at 06:00 UTC
  1. Ingest Amazon orders from S3 → BigQuery raw table
  2. Ingest Shopify orders from API → BigQuery raw table
  3. Run dbt transformations (staging → intermediate → marts)
  4. Run dbt tests
  5. Assert freshness KPI (alert if max_lag_days > threshold)

Requirements (install in Airflow environment):
    apache-airflow-providers-google
    apache-airflow-providers-amazon
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ─── Config (pull from Airflow Variables) ────────────────────────────────────

GCP_PROJECT   = Variable.get("GCP_PROJECT",          default_var="analytics_500550161")
BQ_DATASET    = Variable.get("BQ_DATASET",           default_var="analytics_500550161")
S3_BUCKET     = Variable.get("S3_BUCKET",            default_var="my-amazon-reports")
S3_PREFIX     = Variable.get("S3_PREFIX",            default_var="amazon/reports/orders/")
AWS_REGION    = Variable.get("AWS_REGION",           default_var="eu-west-1")
SHOPIFY_SHOP  = Variable.get("SHOPIFY_SHOP",         default_var="")
SHOPIFY_TOKEN = Variable.get("SHOPIFY_ACCESS_TOKEN", default_var="")
DBT_DIR       = Variable.get("DBT_PROJECT_DIR",      default_var="/opt/airflow/dbt")
DBT_PROFILES  = Variable.get("DBT_PROFILES_DIR",     default_var="/opt/airflow/dbt")
DBT_TARGET    = Variable.get("DBT_TARGET",           default_var="prod")

DEFAULT_ARGS = {
    "owner":             "data-engineering",
    "depends_on_past":   False,
    "email_on_failure":  True,
    "email_on_retry":    False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=5),
}


# ─── Python callables ─────────────────────────────────────────────────────────

def ingest_amazon(**context) -> None:
    """Ingest Amazon order report for the DAG execution date."""
    from ingestion.load_amazon_orders import run
    from ingestion.utils import configure_logging

    configure_logging()
    run_date = context["data_interval_start"].date()
    run(
        bucket=S3_BUCKET,
        prefix=S3_PREFIX,
        project=GCP_PROJECT,
        dataset=BQ_DATASET,
        report_date=run_date,
        aws_region=AWS_REGION,
    )


def ingest_shopify(**context) -> None:
    """Ingest Shopify orders updated since the DAG execution date."""
    from ingestion.load_shopify_orders import run
    from ingestion.utils import configure_logging

    configure_logging()
    run_date = context["data_interval_start"].date()
    run(
        shop=SHOPIFY_SHOP,
        token=SHOPIFY_TOKEN,
        project=GCP_PROJECT,
        dataset=BQ_DATASET,
        since_date=run_date,
    )


def check_freshness_lag(**context) -> None:
    """Assert that max_lag_days in mart_kpi_freshness_lag is within threshold.

    Raises RuntimeError to fail the task and trigger alert if SLA is breached.
    """
    from google.cloud import bigquery

    bq = bigquery.Client(project=GCP_PROJECT)
    run_date = context["data_interval_start"].date().isoformat()

    query = f"""
        SELECT
            source_system,
            max_lag_days,
            late_rate_gt_threshold
        FROM `{GCP_PROJECT}.{BQ_DATASET}.mart_kpi_freshness_lag`
        WHERE ingest_date = '{run_date}'
    """
    rows = list(bq.query(query).result())

    breaches = []
    for row in rows:
        if row.max_lag_days and row.max_lag_days > 3:
            breaches.append(
                f"  source={row.source_system}  max_lag={row.max_lag_days}d"
                f"  late_rate={row.late_rate_gt_threshold:.1%}"
            )

    if breaches:
        raise RuntimeError(
            f"Freshness SLA breached for {run_date}:\n" + "\n".join(breaches)
        )

    print(f"Freshness check passed for {run_date}. Rows checked: {len(rows)}")


# ─── DAG definition ───────────────────────────────────────────────────────────

with DAG(
    dag_id="ecommerce_orders_pipeline",
    description="Daily ecommerce orders ingestion + dbt transformation pipeline",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 6 * * *",           # 06:00 UTC daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "data-engineering", "dbt", "bigquery"],
) as dag:

    # ── 1. Ingestion (parallel) ───────────────────────────────────────────────

    t_ingest_amazon = PythonOperator(
        task_id="ingest_amazon_orders",
        python_callable=ingest_amazon,
    )

    t_ingest_shopify = PythonOperator(
        task_id="ingest_shopify_orders",
        python_callable=ingest_shopify,
    )

    # ── 2. dbt staging models ─────────────────────────────────────────────────

    t_dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"dbt run "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_PROFILES} "
            f"--target {DBT_TARGET} "
            f"--select staging "
            f"--no-partial-parse"
        ),
    )

    # ── 3. dbt intermediate models ────────────────────────────────────────────

    t_dbt_intermediate = BashOperator(
        task_id="dbt_run_intermediate",
        bash_command=(
            f"dbt run "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_PROFILES} "
            f"--target {DBT_TARGET} "
            f"--select intermediate"
        ),
    )

    # ── 4. dbt mart models ────────────────────────────────────────────────────

    t_dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"dbt run "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_PROFILES} "
            f"--target {DBT_TARGET} "
            f"--select marts"
        ),
    )

    # ── 5. dbt tests ──────────────────────────────────────────────────────────

    t_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"dbt test "
            f"--project-dir {DBT_DIR} "
            f"--profiles-dir {DBT_PROFILES} "
            f"--target {DBT_TARGET}"
        ),
    )

    # ── 6. Freshness SLA check ────────────────────────────────────────────────

    t_freshness_check = PythonOperator(
        task_id="check_freshness_sla",
        python_callable=check_freshness_lag,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── Dependency graph ──────────────────────────────────────────────────────
    #
    #  ingest_amazon  ──┐
    #                   ├── dbt_staging ── dbt_intermediate ── dbt_marts ── dbt_test ── freshness_check
    #  ingest_shopify ──┘

    [t_ingest_amazon, t_ingest_shopify] >> t_dbt_staging
    t_dbt_staging     >> t_dbt_intermediate
    t_dbt_intermediate >> t_dbt_marts
    t_dbt_marts       >> t_dbt_test
    t_dbt_test        >> t_freshness_check
