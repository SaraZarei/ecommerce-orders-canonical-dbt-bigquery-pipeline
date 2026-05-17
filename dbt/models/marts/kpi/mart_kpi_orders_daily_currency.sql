{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'order_date',
            'data_type': 'date'
        },
        cluster_by = ['source_system', 'currency_canon']
    )
}}

{#
  mart_kpi_orders_daily_currency
  ───────────────────────────────
  Grain: order_date × source_system × currency_canon

  Daily KPI summary table for revenue, order volumes, AOV, and data-quality
  rates. Currency-separated to avoid incorrect cross-currency aggregations.
  Primary table for daily revenue dashboards.
#}

select
    order_date,
    source_system,
    currency_canon,

    count(*)                                                                    as rows_in_fact,
    count(distinct global_order_id)                                             as orders_total,
    count(distinct global_customer_id)                                          as customers_total,

    countif(is_revenue_eligible)                                                as orders_revenue_eligible,
    sum(revenue_amount)                                                         as revenue,

    safe_divide(
        sum(revenue_amount),
        nullif(countif(is_revenue_eligible), 0)
    )                                                                           as aov,

    countif(coalesce(is_cancelled, false))                                      as cancelled_orders,
    countif(coalesce(is_refund_or_return, false))                               as refunded_or_returned_orders,

    safe_divide(
        countif(coalesce(dq_has_issue, false)),
        nullif(count(*), 0)
    )                                                                           as dq_issue_rate

from {{ ref('mart_fact_orders') }}
group by 1, 2, 3
