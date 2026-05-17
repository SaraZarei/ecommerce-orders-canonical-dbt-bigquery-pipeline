"""
ingestion/utils.py
──────────────────
Shared utilities for the ecommerce ingestion pipeline.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery

logger = logging.getLogger(__name__)


# ─── BigQuery helpers ─────────────────────────────────────────────────────────

def get_bq_client(project: str | None = None) -> bigquery.Client:
    """Return an authenticated BigQuery client.

    Uses ADC (Application Default Credentials) in production and the
    GOOGLE_APPLICATION_CREDENTIALS env var in CI / local dev.
    """
    project = project or os.environ["GCP_PROJECT"]
    return bigquery.Client(project=project)


def load_dataframe_to_bq(
    client: bigquery.Client,
    df,
    table_id: str,
    write_disposition: str = "WRITE_APPEND",
    schema: list[bigquery.SchemaField] | None = None,
) -> bigquery.LoadJob:
    """Load a pandas DataFrame into BigQuery.

    Args:
        client:            Authenticated BigQuery client.
        df:                pandas DataFrame to load.
        table_id:          Full table reference, e.g. "project.dataset.table".
        write_disposition: "WRITE_APPEND" (default), "WRITE_TRUNCATE", or
                           "WRITE_EMPTY".
        schema:            Optional explicit schema; inferred when None.

    Returns:
        The completed LoadJob.
    """
    job_config = bigquery.LoadJobConfig(
        write_disposition=write_disposition,
        autodetect=(schema is None),
        schema=schema or [],
    )
    job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
    job.result()  # block until complete
    logger.info(
        "Loaded %d rows → %s  (write_disposition=%s)",
        len(df),
        table_id,
        write_disposition,
    )
    return job


def table_exists(client: bigquery.Client, table_id: str) -> bool:
    """Return True if the BigQuery table already exists."""
    try:
        client.get_table(table_id)
        return True
    except Exception:
        return False


# ─── Time helpers ─────────────────────────────────────────────────────────────

def utcnow() -> datetime:
    """Return timezone-aware UTC datetime."""
    return datetime.now(tz=timezone.utc)


def utcnow_str() -> str:
    """Return UTC datetime as ISO-8601 string (BigQuery TIMESTAMP compatible)."""
    return utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")


# ─── Logging setup ────────────────────────────────────────────────────────────

def configure_logging(level: str = "INFO") -> None:
    """Configure root logger with a human-readable format."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


# ─── Config helpers ───────────────────────────────────────────────────────────

def require_env(*names: str) -> dict[str, str]:
    """Return a dict of env var values; raise if any are missing."""
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise EnvironmentError(
            f"Required environment variable(s) not set: {', '.join(missing)}"
        )
    return {n: os.environ[n] for n in names}


def env(name: str, default: Any = None) -> Any:
    """Return env var value or a default."""
    return os.environ.get(name, default)
