{{
    config(
        materialized = 'table',
        cluster_by = ['source_system']
    )
}}

{#
  mart_dim_customers
  ───────────────────
  Customer dimension. Grain: global_customer_id × source_system.
  Lifetime metrics use only revenue-eligible orders so cancelled /
  refund / test orders do not inflate LTV figures.
#}

with base as (
    select
        global_customer_id,
        source_system,
        email,
        currency_canon,
        order_date,
        is_revenue_eligible,
        revenue_amount
    from {{ ref('mart_fact_orders') }}
    where global_customer_id is not null
),

-- A) Lifetime metrics per customer
agg as (
    select
        global_customer_id,
        source_system,
        any_value(email)                                                    as any_email,
        min(order_date)                                                     as first_order_date_any,
        max(order_date)                                                     as last_order_date_any,
        min(if(is_revenue_eligible, order_date, null))                      as first_order_date_revenue_eligible,
        max(if(is_revenue_eligible, order_date, null))                      as last_order_date_revenue_eligible,
        countif(is_revenue_eligible)                                        as lifetime_orders_revenue_eligible,
        sum(revenue_amount)                                                 as lifetime_revenue
    from base
    group by 1, 2
),

-- B) Per-currency eligible order counts (feeds primary_currency + multi_currency)
currency_counts as (
    select
        global_customer_id,
        source_system,
        currency_canon,
        countif(is_revenue_eligible)                                        as eligible_orders_in_currency
    from base
    group by 1, 2, 3
),

-- C) Primary currency = most-used currency among eligible orders
primary_currency as (
    select * except (rn)
    from (
        select
            global_customer_id,
            source_system,
            currency_canon                                                  as primary_currency,
            eligible_orders_in_currency,
            row_number() over (
                partition by global_customer_id, source_system
                order by eligible_orders_in_currency desc, currency_canon
            )                                                               as rn
        from currency_counts
        where eligible_orders_in_currency > 0
    )
    where rn = 1
),

-- D) Number of distinct currencies used (eligible orders only)
multi_currency as (
    select
        global_customer_id,
        source_system,
        countif(eligible_orders_in_currency > 0)                            as num_currencies_used
    from currency_counts
    group by 1, 2
)

select
    a.*,
    p.primary_currency,
    m.num_currencies_used,
    (m.num_currencies_used > 1)                                             as is_multi_currency_customer,
    date_diff(current_date(), a.last_order_date_any, day)                  as days_since_last_order_any
from agg a
left join primary_currency p using (global_customer_id, source_system)
left join multi_currency   m using (global_customer_id, source_system)
