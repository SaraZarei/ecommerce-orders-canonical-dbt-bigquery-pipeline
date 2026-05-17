{{
    config(
        materialized = 'table',
        partition_by = {
            'field': 'ingest_date',
            'data_type': 'date'
        },
        cluster_by = ['amazon_order_id']
    )
}}

{#
  stg_amazon_orders
  ─────────────────
  Cleans and validates raw Amazon order rows from the landing table.
  Still source-shaped (Amazon schema preserved).
  Adds: cleaned columns, DQ flags, derived dates, canonical enums.
#}

with src as (
    select *
    from {{ source('raw', 'very_raw_amazon_orders') }}
),

clean as (
    select
        *,

        -- ── ORDER ID ──────────────────────────────────────────────────────────
        nullif(trim(amazon_order_id), '')                              as amazon_order_id_cleaned,
        (nullif(trim(amazon_order_id), '') is null)                    as dq_amazon_order_id_is_null,

        -- ── ORDER TOTAL ───────────────────────────────────────────────────────
        (order_total is null)                                          as dq_order_total_is_null,
        (order_total is not null and order_total < 0)                  as dq_order_total_is_negative,
        cast(order_total as numeric)                                   as order_total_numeric,

        -- ── PURCHASE DATE ─────────────────────────────────────────────────────
        (purchase_date is null)                                        as dq_purchase_date_is_null,
        (
            purchase_date is not null
            and date(purchase_date) > current_date()
        )                                                              as dq_purchase_date_is_future,
        (
            purchase_date is not null
            and date(purchase_date) < date '{{ var("min_order_date") }}'
        )                                                              as dq_purchase_date_is_too_old,
        date(purchase_date)                                            as order_date,

        -- ── INGESTED_AT → INGEST_DATE ─────────────────────────────────────────
        date(ingested_at)                                              as ingest_date,
        (ingested_at is null)                                          as dq_ingested_at_is_null,
        (
            ingested_at is not null
            and purchase_date is not null
            and ingested_at < purchase_date
        )                                                              as dq_ingested_at_is_before_purchase_date,

        -- ── LAST_UPDATED_DATE ─────────────────────────────────────────────────
        (last_updated_date is null)                                    as dq_last_updated_date_is_null,
        (
            last_updated_date is not null
            and purchase_date is not null
            and last_updated_date < purchase_date
        )                                                              as dq_last_updated_date_is_before_purchase_date,

        -- ── SOURCE FILE ───────────────────────────────────────────────────────
        nullif(trim(source_file), '')                                  as source_file_cleaned,
        (nullif(trim(source_file), '') is null)                        as dq_source_file_is_null,
        safe_cast(
            regexp_extract(source_file, r'\d{4}-\d{2}-\d{2}') as date
        )                                                              as source_file_date,
        (
            date(ingested_at) is not null
            and source_file is not null
            and date(ingested_at) != safe_cast(
                regexp_extract(source_file, r'\d{4}-\d{2}-\d{2}') as date
            )
        )                                                              as dq_source_file_date_mismatch_ingest_date,

        -- ── CURRENCY ─────────────────────────────────────────────────────────
        upper(nullif(trim(currency), ''))                              as currency_cleaned,
        (upper(nullif(trim(currency), '')) is null)                    as dq_currency_is_null,
        (
            upper(nullif(trim(currency), '')) is not null
            and not regexp_contains(
                upper(nullif(trim(currency), '')), r'^[A-Z]{3}$'
            )
        )                                                              as dq_currency_invalid_format

    from src
),

order_status_mapped as (
    select
        *,
        nullif(trim(order_status), '')                                 as order_status_raw,
        case
            when nullif(trim(order_status), '') is null                then null
            when lower(trim(order_status)) in ('cancelled', 'canceled') then 'CANCELLED'
            when lower(trim(order_status)) in ('complete', 'completed') then 'COMPLETED'
            when lower(trim(order_status)) = 'pending'                 then 'PENDING'
            when lower(trim(order_status)) = 'refunded'                then 'REFUNDED'
            when lower(trim(order_status)) = 'returned'                then 'RETURNED'
            when lower(trim(order_status)) = 'shipped'                 then 'SHIPPED'
            when lower(trim(order_status)) = 'unshipped'               then 'UNSHIPPED'
            else upper(trim(order_status))
        end                                                            as order_status_cleaned
    from clean
),

order_status_flags as (
    select
        *,
        (order_status_raw is null)                                     as dq_order_status_is_null,
        (
            order_status_cleaned is not null
            and order_status_cleaned not in (
                'CANCELLED', 'COMPLETED', 'PENDING',
                'REFUNDED', 'RETURNED', 'SHIPPED', 'UNSHIPPED'
            )
        )                                                              as dq_order_status_is_invalid
    from order_status_mapped
),

fulfillment_channel_mapped as (
    select
        *,
        nullif(trim(fulfillment_channel), '')                          as fulfillment_channel_raw,
        case
            when nullif(trim(fulfillment_channel), '') is null         then null
            when upper(trim(fulfillment_channel)) = 'AFN'              then 'AMAZON'
            when upper(trim(fulfillment_channel)) = 'MFN'              then 'MERCHANT'
            else upper(trim(fulfillment_channel))
        end                                                            as fulfillment_channel_cleaned
    from order_status_flags
),

fulfillment_channel_flags as (
    select
        *,
        (fulfillment_channel_cleaned is null)                          as dq_fulfillment_channel_is_null,
        (
            fulfillment_channel_cleaned is not null
            and fulfillment_channel_cleaned not in ('AMAZON', 'MERCHANT')
        )                                                              as dq_fulfillment_channel_invalid
    from fulfillment_channel_mapped
),

ship_country_clean as (
    select
        *,
        upper(nullif(trim(ship_country), ''))                          as ship_country_cleaned,
        (upper(nullif(trim(ship_country), '')) is null)                as dq_ship_country_is_null,
        (
            upper(nullif(trim(ship_country), '')) is not null
            and not regexp_contains(
                upper(nullif(trim(ship_country), '')), r'^[A-Z]{2}$'
            )
        )                                                              as dq_ship_country_invalid
    from fulfillment_channel_flags
)

select * from ship_country_clean
