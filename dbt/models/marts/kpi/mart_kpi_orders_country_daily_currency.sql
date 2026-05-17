{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'order_date',
            'data_type': 'date'
        },
        cluster_by = ['source_system', 'shipping_country_canon', 'currency_canon']
    )
}}

{#
  mart_kpi_orders_country_daily_currency
  ───────────────────────────────────────
  Grain: order_date × source_system × shipping_country_canon × currency_canon

  Geo breakdown KPI mart. Powers country-level revenue maps, top-country
  bar charts, and AOV-by-country analysis. Currency-separated for correctness.
#}

select
    order_date,
    source_system,
    shipping_country_canon,
    currency_canon,

    count(distinct global_order_id)                                             as orders_total,
    count(distinct global_customer_id)                                          as customers_total,

    countif(is_revenue_eligible)                                                as orders_revenue_eligible,
    sum(revenue_amount)                                                         as revenue,

    safe_divide(
        sum(revenue_amount),
        nullif(countif(is_revenue_eligible), 0)
    )                                                                           as aov

from {{ ref('mart_fact_orders') }}
group by 1, 2, 3, 4
