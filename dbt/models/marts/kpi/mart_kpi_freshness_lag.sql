{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'ingest_date',
            'data_type': 'date'
        },
        cluster_by = ['source_system']
    )
}}

{#
  mart_kpi_freshness_lag
  ───────────────────────
  Grain: ingest_date × source_system

  Pipeline observability / SLA monitoring mart.
  Tracks how timely data arrives — average and max lag between order date
  and ingestion date, late-arrival counts, and load volume sanity checks.

  Configured late threshold: {{ var('freshness_lag_threshold_days') }} days.
#}

select
    ingest_date,
    source_system,

    count(*)                                                                    as rows_loaded,
    count(distinct global_order_id)                                             as orders_loaded,

    avg(date_diff(ingest_date, order_date, day))                               as avg_lag_days,
    max(date_diff(ingest_date, order_date, day))                               as max_lag_days,

    countif(
        date_diff(ingest_date, order_date, day) > {{ var('freshness_lag_threshold_days') }}
    )                                                                           as late_orders_gt_threshold,

    safe_divide(
        countif(
            date_diff(ingest_date, order_date, day) > {{ var('freshness_lag_threshold_days') }}
        ),
        nullif(count(*), 0)
    )                                                                           as late_rate_gt_threshold

from {{ ref('mart_fact_orders') }}
where ingest_date is not null
  and order_date  is not null
group by 1, 2
