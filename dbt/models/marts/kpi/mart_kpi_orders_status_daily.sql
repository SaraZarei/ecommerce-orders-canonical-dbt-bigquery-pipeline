{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'order_date',
            'data_type': 'date'
        },
        cluster_by = ['source_system', 'order_status_canon']
    )
}}

{#
  mart_kpi_orders_status_daily
  ─────────────────────────────
  Grain: order_date × source_system × order_status_canon

  Operational / funnel monitoring mart. Used by Ops and Customer Support to
  detect cancellation spikes, pending backlogs, and fulfillment issues.
  Because revenue_amount is already 0 for non-eligible orders in the fact,
  SUM(revenue_amount) here is naturally revenue-safe.
#}

select
    order_date,
    source_system,
    order_status_canon,

    count(distinct global_order_id)                                             as orders,
    count(distinct global_customer_id)                                          as customers,
    sum(revenue_amount)                                                         as revenue_eligible_only

from {{ ref('mart_fact_orders') }}
group by 1, 2, 3
