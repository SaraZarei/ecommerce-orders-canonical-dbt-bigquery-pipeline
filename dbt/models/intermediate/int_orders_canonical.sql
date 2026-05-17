{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'order_date',
            'data_type': 'date'
        },
        cluster_by = ['source_system', 'order_id']
    )
}}

{#
  int_orders_canonical
  ─────────────────────
  Final canonical intermediate layer.
  Grain: 1 row per global_order_id (latest version wins).

  Steps applied:
    1. Deduplicate — keep latest update per order
    2. Build global_customer_id
    3. Standardize status semantics (order_status_canon, payment_status,
       fulfillment_status_canon)
    4. Standardize money fields (NUMERIC + rounding)
    5. Standardize currency + country to final canonical form
    6. Apply business flags (is_test_order, is_cancelled, is_refund_or_return)
    7. DQ rollup flag (dq_has_issue)
    8. Derive best-available event timestamp
#}

with base as (
    select *
    from {{ ref('int_amazon_shopify_orders') }}
),

-- 1) Deduplicate — keep the latest record per order
deduped as (
    select *
    from (
        select
            b.*,
            row_number() over (
                partition by global_order_id
                order by
                    coalesce(order_updated_at, order_processed_at, order_created_at) desc,
                    ingested_at desc
            ) as rn
        from base b
    )
    where rn = 1
),

-- 2) Unified customer key
with_customer_key as (
    select
        *,
        case
            when customer_id is null then null
            else concat(source_system, ':', cast(customer_id as string))
        end as global_customer_id
    from deduped
),

-- 3) Standardize statuses
status_standardized as (
    select
        *,
        case
            when order_status is null                                    then null
            when upper(trim(order_status)) in ('CANCELLED','CANCELED')  then 'CANCELLED'
            when upper(trim(order_status)) in ('COMPLETED','COMPLETE')  then 'COMPLETED'
            when upper(trim(order_status)) = 'PENDING'                  then 'PENDING'
            when upper(trim(order_status)) = 'REFUNDED'                 then 'REFUNDED'
            when upper(trim(order_status)) = 'RETURNED'                 then 'RETURNED'
            when upper(trim(order_status)) = 'SHIPPED'                  then 'SHIPPED'
            when upper(trim(order_status)) = 'UNSHIPPED'               then 'UNSHIPPED'
            else upper(trim(order_status))
        end as order_status_canon,

        case
            when financial_status is null then null
            else upper(trim(financial_status))
        end as payment_status,

        case
            when source_system = 'amazon'       then upper(trim(order_status))
            when fulfillment_status is not null  then upper(trim(fulfillment_status))
            else null
        end as fulfillment_status_canon

    from with_customer_key
),

-- 4) Standardize money → NUMERIC + round to 2 dp
money_standardized as (
    select
        *,
        round(cast(order_total as numeric),    2) as order_total_num,
        round(cast(subtotal_price as numeric),  2) as subtotal_price_num,
        round(cast(total_discounts as numeric), 2) as total_discounts_num,
        round(cast(total_tax as numeric),       2) as total_tax_num
    from status_standardized
),

-- 5) Canonical currency + country
geo_standardized as (
    select
        *,
        upper(nullif(trim(currency), ''))          as currency_canon,
        upper(nullif(trim(shipping_country), ''))  as shipping_country_canon
    from money_standardized
),

-- 6) Business flags
business_flags as (
    select
        *,
        (source_system = 'shopify' and is_test = true)   as is_test_order,
        (order_status_canon = 'CANCELLED')               as is_cancelled,
        (order_status_canon in ('REFUNDED','RETURNED'))  as is_refund_or_return
    from geo_standardized
),

-- 7) DQ rollup flag
dq_rollup as (
    select
        *,
        (global_order_id is null)                                                           as dq_global_order_id_is_null,
        (order_id is null)                                                                  as dq_order_id_is_null,
        (order_created_at is null)                                                          as dq_order_created_at_is_null,
        (order_total_num is null)                                                           as dq_order_total_is_null,
        (order_total_num is not null and order_total_num < 0)                               as dq_order_total_is_negative,
        (
            currency_canon is not null
            and not regexp_contains(currency_canon, r'^[A-Z]{3}$')
        )                                                                                   as dq_currency_invalid_format,
        (
            shipping_country_canon is not null
            and not regexp_contains(shipping_country_canon, r'^[A-Z]{2}$')
        )                                                                                   as dq_shipping_country_invalid_format,
        (
            global_order_id is null
            or order_id is null
            or order_created_at is null
            or order_total_num is null
            or (order_total_num is not null and order_total_num < 0)
            or (
                currency_canon is not null
                and not regexp_contains(currency_canon, r'^[A-Z]{3}$')
            )
            or (
                shipping_country_canon is not null
                and not regexp_contains(shipping_country_canon, r'^[A-Z]{2}$')
            )
        )                                                                                   as dq_has_issue
    from business_flags
)

-- 8) Best-available event timestamp
select
    *,
    coalesce(order_created_at, order_processed_at, order_updated_at) as order_event_ts,
    date(
        coalesce(order_created_at, order_processed_at, order_updated_at)
    )                                                                 as order_event_date
from dq_rollup
